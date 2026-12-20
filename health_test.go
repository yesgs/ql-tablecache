package tablecache

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSharedHealthAndUnchangedPublication(t *testing.T) {
	r := testRedis(t)
	ctx := context.Background()
	broken := false
	load := func(context.Context) (map[int]string, error) {
		if broken {
			return nil, errors.New("source failed")
		}
		return map[int]string{1: "v"}, nil
	}
	a, b := makeCache(t, r, load), makeCache(t, r, load)
	mustStep(t, a)
	mustStep(t, b)
	key := a.store.keys[0]
	first := a.Health()
	follower := b.Health()
	if first.PublishedAt.IsZero() || !first.PublishedAt.Equal(follower.PublishedAt) || follower.Check.Success != 1 || follower.Refresh.Success != 0 || follower.Updates != 1 || b.Metrics().GetMetrics().SnapshotRows != 1 {
		t.Fatalf("%+v %+v", first, follower)
	}
	if ttl, err := r.TTL(ctx, key).Result(); err != nil || ttl != -1 {
		t.Fatalf("snapshot TTL: %v %v", ttl, err)
	}
	time.Sleep(2 * time.Millisecond)
	nextRound(t, b, r)
	mustStep(t, b)
	mustStep(t, a)
	second := a.Health()
	if !second.PublishedAt.After(first.PublishedAt) || second.Updates != 1 || b.Health().Updates != 1 || second.Refresh.Success != 1 || second.Check.Success != 2 {
		t.Fatalf("%+v", second)
	}
	nextRound(t, b, r)
	broken = true
	if b.step(ctx) == nil || b.Health().Refresh.ConsecutiveFailures != 1 || b.Health().Check.ConsecutiveFailures != 0 {
		t.Fatal(b.Health())
	}
	mustStep(t, a)
	if !a.Health().PublishedAt.Equal(second.PublishedAt) {
		t.Fatal("failure advanced shared time")
	}
	if err := r.HDel(ctx, key, "refreshed_at_ms").Err(); err != nil {
		t.Fatal(err)
	}
	mustStep(t, a)
	missing := a.Health().MissingSince
	mustStep(t, a)
	if missing.IsZero() || !missing.Equal(a.Health().MissingSince) {
		t.Fatal("missing grace reset")
	}
	broken = false
	nextRound(t, b, r)
	mustStep(t, b)
	mustStep(t, a)
	if !a.Health().MissingSince.IsZero() || b.Health().Refresh.ConsecutiveFailures != 0 {
		t.Fatal("did not recover")
	}
}

func TestHealthPollErrorsAndDecode(t *testing.T) {
	r := testRedis(t)
	ctx := context.Background()
	c := makeCache(t, r, func(context.Context) (map[int]string, error) { return map[int]string{}, nil })
	key := c.store.keys[0]
	if err := r.Set(ctx, key, "not a hash", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if c.step(ctx) == nil || !c.Health().MissingSince.IsZero() || c.Health().Check.Failure != 1 {
		t.Fatal(c.Health())
	}
	r.Del(ctx, key)
	r.HSet(ctx, key, "version", "bad", "body", "bad")
	r.Set(ctx, c.store.keys[1], "gate", time.Minute)
	if c.step(ctx) == nil || c.Health().Check.ConsecutiveFailures != 2 || c.IsReady() {
		t.Fatal(c.Health())
	}
}

func TestInterruptedSteps(t *testing.T) {
	r := testRedis(t)
	var attempt int
	c := makeCache(t, r, func(context.Context) (map[int]string, error) {
		attempt++
		switch attempt {
		case 2:
			panic("source")
		case 3:
			return nil, RecoveredPanic("caller caught this")
		case 4:
			return nil, errors.New("ordinary panic text")
		}
		return map[int]string{1: "old"}, nil
	})
	mustStep(t, c)
	old := c.Health()
	run := func(want any) {
		t.Helper()
		defer func() {
			if got := recover(); got != want {
				t.Fatalf("panic=%v want %v", got, want)
			}
		}()
		_ = c.step(t.Context())
	}
	nextRound(t, c, r)
	run("source")
	if !c.health.refreshStarted.IsZero() {
		t.Fatal("refresh still running")
	}
	for range 2 {
		nextRound(t, c, r)
		if c.step(t.Context()) == nil {
			t.Fatal("expected failure")
		}
	}
	h := c.Health()
	if h.Refresh.Failure != 3 || h.Refresh.Panics != 2 || h.Refresh.Success != 1 || h.Refresh.ConsecutiveFailures != 3 || h.Refresh.LastSuccess != old.Refresh.LastSuccess || h.Check.Failure != 0 || h.Refresh.TotalDuration <= old.Refresh.TotalDuration {
		t.Fatal(h)
	}
	nextRound(t, c, r)
	mustStep(t, c)
	if h := c.Health(); h.Refresh.ConsecutiveFailures != 0 || h.Refresh.Panics != 2 {
		t.Fatal(h)
	}
	// A polling panic must not count against the elected publisher.
	saved := c.store
	c.store = redisStore{}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected poll panic")
			}
		}()
		_ = c.step(t.Context())
	}()
	c.store = saved
	if h := c.Health(); h.Check.Panics != 1 || h.Check.Failure != 1 || h.Refresh.Panics != 2 || h.Refresh.Failure != 3 {
		t.Fatal(h)
	}
	mustStep(t, c)
	if h := c.Health(); h.Check.ConsecutiveFailures != 0 || h.Check.Panics != 1 {
		t.Fatal(h)
	}
}
