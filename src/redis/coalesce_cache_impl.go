// Kong-style write coalescing for the Redis fixed-window cache.
//
// When SYNC_RATE_ENABLED is true, descriptors with sync_rate > 0 in their YAML
// rule no longer hit Redis on every request. Instead each replica accumulates
// hits locally in process and a background goroutine flushes the accumulated
// delta to Redis every sync_rate seconds. Trade exactness for throughput:
// worst-case overshoot per window is ~ R * sync_rate * (N-1)/N where R is the
// per-replica request rate and N is the replica count.
//
// Stats semantics with sync_rate enabled:
//   - TotalHits / WithinLimit / OverLimit / NearLimit / OverLimitWithLocalCache
//     are bumped per request as today (so dashboards keep working).
//   - Additional sync_rate-specific counters live under
//     <key>.sync_rate.{local_accepted,local_rejected,flushes,flush_hits,flush_errors,overshoot}
//     and provide visibility into the coalescing behavior.
package redis

import (
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coocood/freecache"
	pb_struct "github.com/envoyproxy/go-control-plane/envoy/extensions/common/ratelimit/v3"
	pb "github.com/envoyproxy/go-control-plane/envoy/service/ratelimit/v3"
	"golang.org/x/net/context"

	"github.com/envoyproxy/ratelimit/src/config"
	"github.com/envoyproxy/ratelimit/src/limiter"
	"github.com/envoyproxy/ratelimit/src/settings"
	"github.com/envoyproxy/ratelimit/src/stats"
	"github.com/envoyproxy/ratelimit/src/utils"
)

// coalesceEntry is per-cache-key state for write coalescing.
// All counters except `flushing` are read on the request hot path with
// atomic loads only — no lock is taken on accept or reject.
type coalesceEntry struct {
	// Pinned at first hit; never mutated thereafter.
	key               string
	perSecond         bool
	limitVal          uint64 // RequestsPerUnit at first hit; flusher uses for Overshoot detection
	syncRateNanos     int64
	expirationSeconds int64

	pendingDelta      atomic.Uint64 // hits accepted locally since last successful flush
	inFlightDelta     atomic.Uint64 // delta currently being flushed; restored to pending on failure
	lastKnownGlobal   atomic.Uint64 // server counter as of last successful flush
	lastUsedUnixNano  atomic.Int64
	lastFlushUnixNano atomic.Int64
	flushing          atomic.Bool

	stats stats.SyncRateStats
}

type CoalescingCache struct {
	inner           limiter.RateLimitCache
	client          Client
	perSecondClient Client // may be nil
	timeSource      utils.TimeSource

	// nowNanos returns the current wall-clock time in nanoseconds. Separated from
	// timeSource (which only returns seconds) so flusher gating has sub-second
	// precision; overridable in tests.
	nowNanos func() int64

	jitterRand                 *rand.Rand
	expirationJitterMaxSeconds int64
	keyGen                     limiter.CacheKeyGenerator
	baseLimiter                *limiter.BaseRateLimiter
	statsManager               stats.Manager
	localCache                 *freecache.Cache
	settings                   settings.Settings

	entries sync.Map // string -> *coalesceEntry

	stop    chan struct{}
	stopped atomic.Bool
	drained chan struct{}
}

// NewCoalescingCache wraps inner with write-coalescing. Returns inner unchanged
// when SYNC_RATE_ENABLED is false. The returned cache implements limiter.RateLimitCache
// and io.Closer; Close() drains pending deltas to Redis before returning.
func NewCoalescingCache(
	inner limiter.RateLimitCache,
	client Client,
	perSecondClient Client,
	timeSource utils.TimeSource,
	cacheKeyPrefix string,
	jitterRand *rand.Rand,
	expirationJitterMaxSeconds int64,
	localCache *freecache.Cache,
	nearLimitRatio float32,
	s settings.Settings,
	statsManager stats.Manager,
) *CoalescingCache {
	c := &CoalescingCache{
		inner:                      inner,
		client:                     client,
		perSecondClient:            perSecondClient,
		timeSource:                 timeSource,
		nowNanos:                   func() int64 { return time.Now().UnixNano() },
		jitterRand:                 jitterRand,
		expirationJitterMaxSeconds: expirationJitterMaxSeconds,
		keyGen:                     limiter.NewCacheKeyGenerator(cacheKeyPrefix),
		baseLimiter:                limiter.NewBaseRateLimit(timeSource, jitterRand, expirationJitterMaxSeconds, localCache, nearLimitRatio, cacheKeyPrefix, statsManager),
		statsManager:               statsManager,
		localCache:                 localCache,
		settings:                   s,
		stop:                       make(chan struct{}),
		drained:                    make(chan struct{}),
	}
	go c.flushLoop()
	go c.reapLoop()
	return c
}

// shouldCoalesce reports whether a rule opts into write coalescing. Rules that
// require exact accounting (quota_mode), are unlimited, or use share_threshold
// wildcards (which produce shared, non-deterministic keys) always passthrough.
func shouldCoalesce(lim *config.RateLimit) bool {
	if lim == nil || lim.SyncRateSeconds <= 0 {
		return false
	}
	if lim.Unlimited || lim.QuotaMode {
		return false
	}
	if len(lim.ShareThresholdKeyPattern) > 0 {
		return false
	}
	return true
}

func (c *CoalescingCache) DoLimit(
	ctx context.Context,
	request *pb.RateLimitRequest,
	limits []*config.RateLimit,
) []*pb.RateLimitResponse_DescriptorStatus {
	n := len(request.Descriptors)
	statuses := make([]*pb.RateLimitResponse_DescriptorStatus, n)

	// Partition descriptors into coalesced and passthrough.
	var coalescedIdx, passthroughIdx []int
	for i := 0; i < n; i++ {
		if shouldCoalesce(limits[i]) {
			coalescedIdx = append(coalescedIdx, i)
		} else {
			passthroughIdx = append(passthroughIdx, i)
		}
	}

	// Passthrough descriptors go to the inner cache as-is. We forward the original
	// request when all descriptors are passthrough (avoids a copy); otherwise
	// build a sub-request with just the passthrough descriptors so the inner
	// cache's response indices match.
	if len(passthroughIdx) == n {
		return c.inner.DoLimit(ctx, request, limits)
	}
	if len(passthroughIdx) > 0 {
		subDescriptors := make([]*pb_struct.RateLimitDescriptor, len(passthroughIdx))
		subLimits := make([]*config.RateLimit, len(passthroughIdx))
		for j, idx := range passthroughIdx {
			subDescriptors[j] = request.Descriptors[idx]
			subLimits[j] = limits[idx]
		}
		subReq := &pb.RateLimitRequest{
			Domain:      request.Domain,
			Descriptors: subDescriptors,
			HitsAddend:  request.HitsAddend,
		}
		subStatuses := c.inner.DoLimit(ctx, subReq, subLimits)
		for j, idx := range passthroughIdx {
			statuses[idx] = subStatuses[j]
		}
	}

	// Coalesced descriptors handled locally.
	if len(coalescedIdx) > 0 {
		hitsAddends := utils.GetHitsAddends(request)
		now := c.timeSource.UnixNow()
		for _, idx := range coalescedIdx {
			statuses[idx] = c.handleCoalesced(request.Domain, request.Descriptors[idx], limits[idx], hitsAddends[idx], now)
		}
	}

	return statuses
}

// handleCoalesced is the hot-path for a single coalesced descriptor.
func (c *CoalescingCache) handleCoalesced(
	domain string,
	descriptor *pb_struct.RateLimitDescriptor,
	limit *config.RateLimit,
	hitsAddend uint64,
	now int64,
) *pb.RateLimitResponse_DescriptorStatus {
	cacheKey := c.keyGen.GenerateCacheKey(domain, descriptor, limit, now)

	// Bump TotalHits to preserve today's user-facing semantics
	// (TotalHits == raw incoming requests). The inner cache will not double-bump
	// because the flusher writes directly to Redis without going through DoLimit.
	limit.Stats.TotalHits.Add(hitsAddend)

	if cacheKey.Key == "" {
		return c.baseLimiter.GetResponseDescriptorStatus("", limiter.NewRateLimitInfo(limit, 0, 0, 0, 0), false, hitsAddend)
	}

	isOverLimitWithLocalCache := c.baseLimiter.IsOverLimitWithLocalCache(cacheKey.Key)

	entry := c.getOrCreateEntry(cacheKey, limit)
	entry.lastUsedUnixNano.Store(c.nowNanos())

	limitVal := uint64(limit.Limit.RequestsPerUnit)

	var limitBeforeIncrease, limitAfterIncrease uint64
	if isOverLimitWithLocalCache {
		// freecache says we're already over for this bucket; respond fast.
		// Pretend we were exactly at the limit so downstream stats see the over-by-N.
		limitBeforeIncrease = limitVal
		limitAfterIncrease = limitVal + hitsAddend
	} else {
		limitBeforeIncrease = entry.lastKnownGlobal.Load() + entry.inFlightDelta.Load() + entry.pendingDelta.Load()
		limitAfterIncrease = limitBeforeIncrease + hitsAddend

		switch {
		case limitAfterIncrease > limitVal && !limit.ShadowMode:
			// Local rejection. Don't add to pendingDelta — match the
			// stop-on-overlimit semantics (Redis counter stays near limit).
			entry.stats.LocalRejected.Add(hitsAddend)
		default:
			// Either under limit, or shadow_mode (which always admits to keep
			// flushed counts consistent with what would have happened without
			// shadow_mode).
			entry.pendingDelta.Add(hitsAddend)
			entry.stats.LocalAccepted.Add(hitsAddend)
		}
	}

	limitInfo := limiter.NewRateLimitInfo(limit, limitBeforeIncrease, limitAfterIncrease, 0, 0)
	return c.baseLimiter.GetResponseDescriptorStatus(cacheKey.Key, limitInfo, isOverLimitWithLocalCache, hitsAddend)
}

func (c *CoalescingCache) getOrCreateEntry(cacheKey limiter.CacheKey, limit *config.RateLimit) *coalesceEntry {
	if existing, ok := c.entries.Load(cacheKey.Key); ok {
		return existing.(*coalesceEntry)
	}
	expiration := utils.UnitToDivider(limit.Limit.Unit)
	if c.expirationJitterMaxSeconds > 0 && c.jitterRand != nil {
		expiration += c.jitterRand.Int63n(c.expirationJitterMaxSeconds)
	}
	entry := &coalesceEntry{
		key:               cacheKey.Key,
		perSecond:         cacheKey.PerSecond,
		limitVal:          uint64(limit.Limit.RequestsPerUnit),
		syncRateNanos:     int64(limit.SyncRateSeconds * float64(time.Second)),
		expirationSeconds: expiration,
		stats:             c.statsManager.NewSyncRateStats(limit.FullKey),
	}
	actual, _ := c.entries.LoadOrStore(cacheKey.Key, entry)
	return actual.(*coalesceEntry)
}

// flushEntry pushes the entry's pendingDelta to Redis. Concurrent flushes for
// the same entry are serialized via the `flushing` atomic; losers return
// immediately and their hits ride the next tick.
func (c *CoalescingCache) flushEntry(entry *coalesceEntry) {
	if !entry.flushing.CompareAndSwap(false, true) {
		return
	}
	defer entry.flushing.Store(false)

	delta := entry.pendingDelta.Swap(0)
	entry.lastFlushUnixNano.Store(c.nowNanos())
	if delta == 0 {
		return
	}
	entry.inFlightDelta.Store(delta)

	pickedClient := c.client
	if c.perSecondClient != nil && entry.perSecond {
		pickedClient = c.perSecondClient
	}

	var current uint64
	pipeline := pickedClient.PipeAppend(nil, &current, "INCRBY", entry.key, delta)
	pipeline = pickedClient.PipeAppend(pipeline, nil, "EXPIRE", entry.key, entry.expirationSeconds)

	err := pickedClient.PipeDo(pipeline)
	if err != nil {
		// Restore delta and let the next flush retry. Cap so a long Redis outage
		// doesn't grow pending unbounded across many ticks within one bucket.
		c.restoreDelta(entry, delta)
		entry.inFlightDelta.Store(0)
		entry.stats.FlushErrors.Inc()
		return
	}

	entry.lastKnownGlobal.Store(current)
	entry.inFlightDelta.Store(0)
	entry.stats.Flushes.Inc()
	entry.stats.FlushHits.Add(delta)
	if current > entry.limitVal {
		entry.stats.Overshoot.Inc()
	}
}

// restoreDelta puts delta back into pendingDelta on flush failure, capped at
// SyncRateMaxBacklog (or 2*limitVal if 0/unset).
func (c *CoalescingCache) restoreDelta(entry *coalesceEntry, delta uint64) {
	cap := c.settings.SyncRateMaxBacklog
	if cap == 0 {
		cap = entry.limitVal * 2
	}
	for {
		cur := entry.pendingDelta.Load()
		next := cur + delta
		if next > cap {
			next = cap
		}
		if entry.pendingDelta.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (c *CoalescingCache) flushLoop() {
	tick := c.settings.SyncRateFlusherTick
	if tick <= 0 {
		tick = 50 * time.Millisecond
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-ticker.C:
			c.tickFlush()
		}
	}
}

// tickFlush is exported-via-method for tests; flushes any entries whose
// sync_rate-interval has elapsed since their last flush.
func (c *CoalescingCache) tickFlush() {
	now := c.nowNanos()
	c.entries.Range(func(_, v any) bool {
		entry := v.(*coalesceEntry)
		if now-entry.lastFlushUnixNano.Load() >= entry.syncRateNanos {
			c.flushEntry(entry)
		}
		return true
	})
}

func (c *CoalescingCache) reapLoop() {
	interval := c.settings.SyncRateReaperInterval
	if interval <= 0 {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-ticker.C:
			c.reap()
		}
	}
}

// reap evicts entries whose bucket-second window has been closed for at least
// 2 seconds. Each evicted entry is flushed once before deletion so quiet keys
// don't lose accumulated hits.
func (c *CoalescingCache) reap() {
	now := c.nowNanos()
	cutoff := now - 2*time.Second.Nanoseconds()
	c.entries.Range(func(k, v any) bool {
		entry := v.(*coalesceEntry)
		if entry.lastUsedUnixNano.Load() < cutoff {
			c.flushEntry(entry)
			c.entries.Delete(k)
		}
		return true
	})
}

// Flush waits for any unfinished asynchronous work and drains every pending
// delta to Redis. Called on graceful shutdown via Close, and also exposed for
// tests that need to assert post-flush state.
func (c *CoalescingCache) Flush() {
	// Drain every entry that has pending hits. We iterate twice: once to spawn
	// a synchronous flush per entry, and a second time to ensure entries that
	// accumulated hits during the first pass also drain. Two passes are enough
	// because no new hits arrive once Close has been called (in production)
	// or the test goroutines have stopped (in tests).
	for pass := 0; pass < 2; pass++ {
		c.entries.Range(func(_, v any) bool {
			c.flushEntry(v.(*coalesceEntry))
			return true
		})
	}
	c.inner.Flush()
}

// Close stops background goroutines, drains pending deltas, and is safe to
// call multiple times.
func (c *CoalescingCache) Close() error {
	if c.stopped.CompareAndSwap(false, true) {
		close(c.stop)
		c.Flush()
		close(c.drained)
	} else {
		<-c.drained
	}
	return nil
}

// SetClockFunc overrides the wall-clock function used for sub-second timing
// (flush gating and reaper cutoff). The function must return monotonically
// non-decreasing nanoseconds. Primarily intended for deterministic tests.
func (c *CoalescingCache) SetClockFunc(fn func() int64) { c.nowNanos = fn }

// TickFlushNow runs one pass of the flusher synchronously. Useful for tests
// and for operational tooling that wants to force-evaluate flush eligibility.
func (c *CoalescingCache) TickFlushNow() { c.tickFlush() }

// ReapNow runs one pass of the reaper synchronously.
func (c *CoalescingCache) ReapNow() { c.reap() }

// FlushAllNow flushes every entry once, ignoring per-entry sync_rate gating.
func (c *CoalescingCache) FlushAllNow() {
	c.entries.Range(func(_, v any) bool {
		c.flushEntry(v.(*coalesceEntry))
		return true
	})
}

// EntryCount returns the number of in-memory coalescing entries. Sampled by
// dashboards and used by tests to assert reaper behavior.
func (c *CoalescingCache) EntryCount() int {
	n := 0
	c.entries.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}
