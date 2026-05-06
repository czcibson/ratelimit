package redis_test

import (
	"context"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coocood/freecache"
	pb "github.com/envoyproxy/go-control-plane/envoy/service/ratelimit/v3"
	"github.com/golang/mock/gomock"
	gostats "github.com/lyft/gostats"
	"github.com/mediocregopher/radix/v4"
	"github.com/stretchr/testify/assert"

	"github.com/envoyproxy/ratelimit/src/config"
	"github.com/envoyproxy/ratelimit/src/redis"
	"github.com/envoyproxy/ratelimit/src/settings"
	"github.com/envoyproxy/ratelimit/src/stats"
	"github.com/envoyproxy/ratelimit/test/common"
	mock_limiter "github.com/envoyproxy/ratelimit/test/mocks/limiter"
	mock_redis "github.com/envoyproxy/ratelimit/test/mocks/redis"
	mockstats "github.com/envoyproxy/ratelimit/test/mocks/stats"
	mock_utils "github.com/envoyproxy/ratelimit/test/mocks/utils"
)

type coalesceTestFixture struct {
	cache      *redis.CoalescingCache
	client     *mock_redis.MockClient
	inner      *mock_limiter.MockRateLimitCache
	timeSource *mock_utils.MockTimeSource
	clock      *mockTestClock
	store      gostats.Store
	sm         stats.Manager
}

func newCoalesceTestCache(t *testing.T, ctrl *gomock.Controller) *coalesceTestFixture {
	t.Helper()
	store := gostats.NewStore(gostats.NewNullSink(), false)
	sm := mockstats.NewMockStatManager(store)
	client := mock_redis.NewMockClient(ctrl)
	inner := mock_limiter.NewMockRateLimitCache(ctrl)
	timeSource := mock_utils.NewMockTimeSource(ctrl)
	clock := &mockTestClock{}
	s := settings.Settings{
		SyncRateEnabled:        true,
		SyncRateFlusherTick:    1 * time.Hour,
		SyncRateReaperInterval: 1 * time.Hour,
	}
	c := redis.NewCoalescingCache(inner, client, nil, timeSource, "", rand.New(rand.NewSource(1)), 0, nil, 0.8, s, sm)
	c.SetClockFunc(clock.Now)
	// Close()/Flush() always propagate to the inner cache. Pre-allow it so tests
	// can defer Close without bookkeeping.
	inner.EXPECT().Flush().AnyTimes()
	return &coalesceTestFixture{cache: c, client: client, inner: inner, timeSource: timeSource, clock: clock, store: store, sm: sm}
}

// mockTestClock is a controllable nanosecond clock for tests.
type mockTestClock struct{ ns atomic.Int64 }

func (c *mockTestClock) Now() int64              { return c.ns.Load() }
func (c *mockTestClock) Advance(d time.Duration) { c.ns.Add(int64(d)) }
func (c *mockTestClock) Set(d time.Duration)     { c.ns.Store(int64(d)) }

func pipeAppendCoalesce(pipeline redis.Pipeline, rcv interface{}, cmd, key string, args ...interface{}) redis.Pipeline {
	return append(pipeline, redis.PipelineAction{
		Action: radix.FlatCmd(rcv, cmd, append([]interface{}{key}, args...)...),
		Key:    key,
	})
}

// rate limit with sync_rate=0.1 (i.e. 100ms flush interval).
func newCoalesceLimit(sm stats.Manager, key string, rps uint32) *config.RateLimit {
	lim := config.NewRateLimit(rps, pb.RateLimitResponse_RateLimit_SECOND, sm.NewStats(key), false, false, false, "", nil, false)
	lim.SyncRateSeconds = 0.1
	return lim
}

func TestCoalescePassthroughWhenSyncRateZero(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	f := newCoalesceTestCache(t, ctrl)
	defer f.cache.Close()

	noCoalesce := config.NewRateLimit(10, pb.RateLimitResponse_RateLimit_SECOND, f.sm.NewStats("nocoal"), false, false, false, "", nil, false)
	req := common.NewRateLimitRequest("d", [][][2]string{{{"k", "v"}}}, 1)
	limits := []*config.RateLimit{noCoalesce}

	expected := []*pb.RateLimitResponse_DescriptorStatus{{Code: pb.RateLimitResponse_OK, CurrentLimit: noCoalesce.Limit, LimitRemaining: 9}}
	f.inner.EXPECT().DoLimit(gomock.Any(), req, limits).Return(expected)

	got := f.cache.DoLimit(context.Background(), req, limits)
	assert.Equal(t, expected, got)
	assert.Equal(t, 0, f.cache.EntryCount(), "passthrough should not create entries")
}

func TestCoalesceCoalescesHitsWithinInterval(t *testing.T) {
	assert := assert.New(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	f := newCoalesceTestCache(t, ctrl)
	defer f.cache.Close()

	limit := newCoalesceLimit(f.sm, "tenantA", 1000)
	req := common.NewRateLimitRequest("d", [][][2]string{{{"tenant", "A"}}}, 1)
	limits := []*config.RateLimit{limit}

	f.timeSource.EXPECT().UnixNow().Return(int64(1000)).AnyTimes()
	f.clock.Set(0)

	for i := 0; i < 50; i++ {
		statuses := f.cache.DoLimit(context.Background(), req, limits)
		assert.Equal(pb.RateLimitResponse_OK, statuses[0].Code)
	}

	// One flush should batch all 50 hits into a single INCRBY+EXPIRE pipeline.
	f.clock.Advance(200 * time.Millisecond) // sync_rate=0.1s elapsed
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "INCRBY", "d_tenant_A_1000", uint64(50)).
		SetArg(1, uint64(50)).DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "EXPIRE", "d_tenant_A_1000", int64(1)).
		DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeDo(gomock.Any()).Return(nil)

	f.cache.TickFlushNow()

	assert.EqualValues(50, limit.Stats.TotalHits.Value(), "TotalHits should match raw requests")
	assert.EqualValues(50, f.store.NewCounter("tenantA.sync_rate.flush_hits").Value())
	assert.EqualValues(1, f.store.NewCounter("tenantA.sync_rate.flushes").Value())
	assert.EqualValues(50, f.store.NewCounter("tenantA.sync_rate.local_accepted").Value())
}

func TestCoalesceLocalProjectionRejects(t *testing.T) {
	assert := assert.New(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	f := newCoalesceTestCache(t, ctrl)
	defer f.cache.Close()

	limit := newCoalesceLimit(f.sm, "tenantB", 5)
	req := common.NewRateLimitRequest("d", [][][2]string{{{"tenant", "B"}}}, 1)
	limits := []*config.RateLimit{limit}

	f.timeSource.EXPECT().UnixNow().Return(int64(2000)).AnyTimes()
	f.clock.Set(0)

	for i := 0; i < 8; i++ {
		statuses := f.cache.DoLimit(context.Background(), req, limits)
		if i < 5 {
			assert.Equal(pb.RateLimitResponse_OK, statuses[0].Code, "request %d should be OK", i)
		} else {
			assert.Equal(pb.RateLimitResponse_OVER_LIMIT, statuses[0].Code, "request %d should be OVER_LIMIT", i)
		}
	}

	assert.EqualValues(5, f.store.NewCounter("tenantB.sync_rate.local_accepted").Value())
	assert.EqualValues(3, f.store.NewCounter("tenantB.sync_rate.local_rejected").Value())
	assert.EqualValues(8, limit.Stats.TotalHits.Value())
	assert.EqualValues(3, limit.Stats.OverLimit.Value())
	assert.EqualValues(5, limit.Stats.WithinLimit.Value())

	// Defer Close will drain the 5 pending hits — set up the expectation.
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "INCRBY", gomock.Any(), uint64(5)).
		SetArg(1, uint64(5)).DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "EXPIRE", gomock.Any(), int64(1)).
		DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeDo(gomock.Any()).Return(nil)
}

func TestCoalesceFlushFailureRestoresDelta(t *testing.T) {
	assert := assert.New(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	f := newCoalesceTestCache(t, ctrl)
	defer f.cache.Close()

	limit := newCoalesceLimit(f.sm, "tenantC", 1000)
	req := common.NewRateLimitRequest("d", [][][2]string{{{"tenant", "C"}}}, 1)
	limits := []*config.RateLimit{limit}

	f.timeSource.EXPECT().UnixNow().Return(int64(3000)).AnyTimes()
	f.clock.Set(0)

	for i := 0; i < 10; i++ {
		f.cache.DoLimit(context.Background(), req, limits)
	}

	f.clock.Advance(200 * time.Millisecond)
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "INCRBY", gomock.Any(), uint64(10)).
		DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "EXPIRE", gomock.Any(), int64(1)).
		DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeDo(gomock.Any()).Return(redis.RedisError("redis is down"))

	f.cache.TickFlushNow()
	assert.EqualValues(1, f.store.NewCounter("tenantC.sync_rate.flush_errors").Value())

	f.clock.Advance(200 * time.Millisecond)
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "INCRBY", gomock.Any(), uint64(10)).
		SetArg(1, uint64(10)).DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "EXPIRE", gomock.Any(), int64(1)).
		DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeDo(gomock.Any()).Return(nil)

	f.cache.TickFlushNow()
	assert.EqualValues(10, f.store.NewCounter("tenantC.sync_rate.flush_hits").Value(),
		"restored delta should be flushed on retry")
}

func TestCoalesceConcurrentHitsDuringFlush(t *testing.T) {
	assert := assert.New(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	f := newCoalesceTestCache(t, ctrl)
	defer f.cache.Close()

	limit := newCoalesceLimit(f.sm, "tenantD", 100000)
	req := common.NewRateLimitRequest("d", [][][2]string{{{"tenant", "D"}}}, 1)
	limits := []*config.RateLimit{limit}

	f.timeSource.EXPECT().UnixNow().Return(int64(4000)).AnyTimes()
	f.clock.Set(0)

	const N = 1000
	const goroutines = 20
	var wg sync.WaitGroup
	hitsPerG := N / goroutines
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < hitsPerG; i++ {
				f.cache.DoLimit(context.Background(), req, limits)
			}
		}()
	}
	wg.Wait()

	f.clock.Advance(200 * time.Millisecond)
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "INCRBY", gomock.Any(), uint64(N)).
		SetArg(1, uint64(N)).DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "EXPIRE", gomock.Any(), int64(1)).
		DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeDo(gomock.Any()).Return(nil)

	f.cache.TickFlushNow()

	assert.EqualValues(N, f.store.NewCounter("tenantD.sync_rate.flush_hits").Value(),
		"all concurrent hits should appear in flushed delta")
	assert.EqualValues(N, limit.Stats.TotalHits.Value())
}

func TestCoalesceReaperEvictsStaleEntries(t *testing.T) {
	assert := assert.New(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	f := newCoalesceTestCache(t, ctrl)
	defer f.cache.Close()

	limit := newCoalesceLimit(f.sm, "tenantE", 1000)
	req := common.NewRateLimitRequest("d", [][][2]string{{{"tenant", "E"}}}, 1)
	limits := []*config.RateLimit{limit}

	f.timeSource.EXPECT().UnixNow().Return(int64(5000)).AnyTimes()
	f.clock.Set(0)

	for i := 0; i < 5; i++ {
		f.cache.DoLimit(context.Background(), req, limits)
	}
	assert.Equal(1, f.cache.EntryCount(), "entry should exist after first hit")

	f.clock.Advance(3 * time.Second)
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "INCRBY", gomock.Any(), uint64(5)).
		SetArg(1, uint64(5)).DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "EXPIRE", gomock.Any(), int64(1)).
		DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeDo(gomock.Any()).Return(nil)

	f.cache.ReapNow()
	assert.Equal(0, f.cache.EntryCount(), "stale entry should be evicted")
}

func TestCoalesceFlushDrainsOnClose(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	f := newCoalesceTestCache(t, ctrl)

	limit := newCoalesceLimit(f.sm, "tenantF", 1000)
	req := common.NewRateLimitRequest("d", [][][2]string{{{"tenant", "F"}}}, 1)
	limits := []*config.RateLimit{limit}

	f.timeSource.EXPECT().UnixNow().Return(int64(6000)).AnyTimes()

	for i := 0; i < 7; i++ {
		f.cache.DoLimit(context.Background(), req, limits)
	}

	// Close should drain even though sync_rate hasn't elapsed.
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "INCRBY", gomock.Any(), uint64(7)).
		SetArg(1, uint64(7)).DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "EXPIRE", gomock.Any(), int64(1)).
		DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeDo(gomock.Any()).Return(nil)

	assert.NoError(t, f.cache.Close())
	assert.EqualValues(t, 7, f.store.NewCounter("tenantF.sync_rate.flush_hits").Value())
}

func TestCoalesceMixedPassthroughAndCoalesced(t *testing.T) {
	assert := assert.New(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	f := newCoalesceTestCache(t, ctrl)
	defer f.cache.Close()

	coalLim := newCoalesceLimit(f.sm, "tenantG_coal", 1000)
	passLim := config.NewRateLimit(50, pb.RateLimitResponse_RateLimit_SECOND, f.sm.NewStats("tenantG_pass"), false, false, false, "", nil, false)

	req := common.NewRateLimitRequest("d", [][][2]string{
		{{"tenant", "G_coal"}},
		{{"tenant", "G_pass"}},
	}, 1)
	limits := []*config.RateLimit{coalLim, passLim}

	f.timeSource.EXPECT().UnixNow().Return(int64(7000)).AnyTimes()

	f.inner.EXPECT().DoLimit(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, subReq *pb.RateLimitRequest, subLimits []*config.RateLimit) []*pb.RateLimitResponse_DescriptorStatus {
			assert.Len(subReq.Descriptors, 1, "passthrough sub-request should contain only 1 descriptor")
			assert.Equal(passLim, subLimits[0])
			return []*pb.RateLimitResponse_DescriptorStatus{{Code: pb.RateLimitResponse_OK, CurrentLimit: passLim.Limit, LimitRemaining: 49}}
		},
	)

	statuses := f.cache.DoLimit(context.Background(), req, limits)
	assert.Len(statuses, 2)
	assert.Equal(pb.RateLimitResponse_OK, statuses[0].Code) // coalesced
	assert.Equal(pb.RateLimitResponse_OK, statuses[1].Code) // passthrough
	assert.Equal(1, f.cache.EntryCount(), "only the coalesced rule should create an entry")

	// Drain the 1 coalesced hit on Close.
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "INCRBY", gomock.Any(), uint64(1)).
		SetArg(1, uint64(1)).DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "EXPIRE", gomock.Any(), int64(1)).
		DoAndReturn(pipeAppendCoalesce)
	f.client.EXPECT().PipeDo(gomock.Any()).Return(nil)
}

func TestCoalesceLocalCacheFastPath(t *testing.T) {
	assert := assert.New(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	store := gostats.NewStore(gostats.NewNullSink(), false)
	sm := mockstats.NewMockStatManager(store)
	client := mock_redis.NewMockClient(ctrl)
	inner := mock_limiter.NewMockRateLimitCache(ctrl)
	_ = inner
	timeSource := mock_utils.NewMockTimeSource(ctrl)
	clock := &mockTestClock{}
	localCache := freecache.NewCache(1024 * 1024)
	s := settings.Settings{
		SyncRateEnabled:        true,
		SyncRateFlusherTick:    1 * time.Hour,
		SyncRateReaperInterval: 1 * time.Hour,
	}
	c := redis.NewCoalescingCache(inner, client, nil, timeSource, "", rand.New(rand.NewSource(1)), 0, localCache, 0.8, s, sm)
	c.SetClockFunc(clock.Now)
	defer c.Close()

	limit := newCoalesceLimit(sm, "tenantH", 5)
	req := common.NewRateLimitRequest("d", [][][2]string{{{"tenant", "H"}}}, 1)
	limits := []*config.RateLimit{limit}

	timeSource.EXPECT().UnixNow().Return(int64(8000)).AnyTimes()
	clock.Set(0)

	// Drive the rule over the limit. 6th request should be rejected and freecache marked.
	for i := 0; i < 6; i++ {
		c.DoLimit(context.Background(), req, limits)
	}

	// Subsequent requests should hit the freecache fast path. Verify by counter.
	for i := 0; i < 4; i++ {
		statuses := c.DoLimit(context.Background(), req, limits)
		assert.Equal(pb.RateLimitResponse_OVER_LIMIT, statuses[0].Code)
	}
	assert.EqualValues(4, limit.Stats.OverLimitWithLocalCache.Value(),
		"freecache fast path should bump OverLimitWithLocalCache for follow-up requests")

	// Defer Close drains the 5 admitted hits.
	client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "INCRBY", gomock.Any(), uint64(5)).
		SetArg(1, uint64(5)).DoAndReturn(pipeAppendCoalesce)
	client.EXPECT().PipeAppend(gomock.Any(), gomock.Any(), "EXPIRE", gomock.Any(), int64(1)).
		DoAndReturn(pipeAppendCoalesce)
	client.EXPECT().PipeDo(gomock.Any()).Return(nil)
	inner.EXPECT().Flush().AnyTimes()
}
