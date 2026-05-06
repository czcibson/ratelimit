package stats

import (
	gostats "github.com/lyft/gostats"
)

// Manager is the interface that wraps initialization of stat structures.
type Manager interface {
	// NewStats provides a RateLimitStats structure associated with a given descriptorKey.
	// Multiple calls with the same descriptorKey argument are guaranteed to be equivalent.
	NewStats(descriptorKey string) RateLimitStats
	// NewSyncRateStats provides a SyncRateStats structure for write-coalescing telemetry.
	// Only called for descriptors with sync_rate > 0, so per-descriptor sync_rate counters
	// are not registered for rules that don't use the feature.
	NewSyncRateStats(descriptorKey string) SyncRateStats
	// Gets stats for a domain (when no descriptors are found)
	// Multiple calls with the same domain argument are guaranteed to be equivalent.
	NewDomainStats(domain string) DomainStats
	// Initializes a ShouldRateLimitStats structure.
	// Multiple calls to this method are idempotent.
	NewShouldRateLimitStats() ShouldRateLimitStats
	// Initializes a ServiceStats structure.
	// Multiple calls to this method are idempotent.
	NewServiceStats() ServiceStats
	// Returns the stats.Store wrapped by the Manager.
	GetStatsStore() gostats.Store
}

type ManagerImpl struct {
	store                gostats.Store
	rlStatsScope         gostats.Scope
	serviceStatsScope    gostats.Scope
	shouldRateLimitScope gostats.Scope
}

// Stats for panic recoveries.
// Identifies if a recovered panic is a redis.RedisError or a ServiceError.
type ShouldRateLimitStats struct {
	RedisError   gostats.Counter
	ServiceError gostats.Counter
}

// Stats for server errors.
// Keeps failure and success metrics.
type ServiceStats struct {
	ConfigLoadSuccess gostats.Counter
	ConfigLoadError   gostats.Counter
	ShouldRateLimit   ShouldRateLimitStats
	GlobalShadowMode  gostats.Counter
}

// Stats for an individual rate limit config entry.
type RateLimitStats struct {
	Key                     string
	TotalHits               gostats.Counter
	OverLimit               gostats.Counter
	NearLimit               gostats.Counter
	OverLimitWithLocalCache gostats.Counter
	WithinLimit             gostats.Counter
	ShadowMode              gostats.Counter
}

// Stats for a domain entry
type DomainStats struct {
	Key      string
	NotFound gostats.Counter
}

// SyncRateStats are per-descriptor counters for write-coalescing.
// Only created for rules with sync_rate > 0.
//
// When sync_rate is enabled the standard counters (TotalHits, WithinLimit, OverLimit, NearLimit)
// reflect what was *flushed to Redis*, not raw incoming requests. Use these for the local view:
//   - LocalAccepted + LocalRejected = total incoming requests for this rule on this replica
//   - TotalHits / (LocalAccepted + LocalRejected) = compression ratio (lower is better)
type SyncRateStats struct {
	// LocalAccepted: hits accepted by the local projection (added to pending delta).
	LocalAccepted gostats.Counter
	// LocalRejected: hits rejected by the local projection without contacting Redis.
	LocalRejected gostats.Counter
	// Flushes: number of successful flushes to Redis.
	Flushes gostats.Counter
	// FlushHits: sum of deltas flushed to Redis. Equals TotalHits at steady state.
	FlushHits gostats.Counter
	// FlushErrors: number of failed flushes. Delta is restored to pending and retried.
	FlushErrors gostats.Counter
	// Overshoot: number of flushes where the value returned from Redis exceeded the limit
	// (i.e. another replica also overshot in the same window).
	Overshoot gostats.Counter
}
