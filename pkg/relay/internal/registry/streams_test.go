package registry_test

import (
	"context"
	"fmt"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/relay/internal/registry"
)

// TestStreamTally_Await: Await returns once the Stream Count's streams were
// taken and forwarded, or the wait ends another way (§9.9).
func TestStreamTally_Await(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		count      uint64
		taken      int // streams taken, and forwarded after the wait began
		cancel     bool
		goneClosed bool
	}{
		{name: "streams counted", count: 2, taken: 2},
		{name: "count unknown", count: math.MaxUint64, taken: 1, cancel: true},
		{name: "deadline", count: 3, taken: 1, cancel: true},
		{name: "session gone", count: 3, taken: 1, goneClosed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tally := registry.NewTrackRegistry().Streams(nil, 1)
				for range tc.taken {
					tally.Taken()
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				gone := make(chan struct{})
				returned := make(chan struct{})
				go func() {
					tally.Await(ctx, tc.count, gone)
					close(returned)
				}()
				synctest.Wait()
				select {
				case <-returned:
					t.Fatal("Await returned with a stream still open")
				default:
				}
				for range tc.taken {
					tally.Forwarded()
				}
				switch {
				case tc.cancel:
					time.Sleep(time.Second)
					synctest.Wait()
					select {
					case <-returned:
						t.Fatal("Await returned short of the Stream Count")
					default:
					}
					cancel()
				case tc.goneClosed:
					close(gone)
				}
				synctest.Wait()
				select {
				case <-returned:
				default:
					t.Fatal("Await did not return")
				}
			})
		})
	}
}

// TestTrackRegistry_ForgetStreams: a forgotten tally starts again from zero.
func TestTrackRegistry_ForgetStreams(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := registry.NewTrackRegistry()
		first := r.Streams(nil, 1)
		first.Taken()
		if r.Streams(nil, 1) != first {
			t.Fatal("Streams returned two tallies for one alias")
		}
		r.ForgetStreams(nil, 1)
		returned := make(chan struct{})
		go func() {
			r.Streams(nil, 1).Await(t.Context(), 0, nil)
			close(returned)
		}()
		synctest.Wait()
		select {
		case <-returned:
		default:
			t.Fatal("the forgotten tally's open stream still counts")
		}
	})
}

// TestTrackRegistry_RemoveUpstreamThen: late runs once the upstream is gone
// from the entry and before its downstreams are told, and only when it has
// any.
func TestTrackRegistry_RemoveUpstreamThen(t *testing.T) {
	t.Parallel()
	r := registry.NewTrackRegistry()
	name := newTestTrackName("late")
	r.AddUpstream(name, &registry.UpstreamSub{ID: 1})
	d := registry.NewDownstreamSub(100, nil, nil, 0)
	r.AddDownstream(name, d)
	ran := false
	r.RemoveUpstreamThen(name, 1, func() {
		ran = true
		if e, ok := r.Get(name.Key()); !ok || len(e.CopyUpstream()) > 0 {
			t.Error("late ran with the upstream still on the entry")
		}
		if d.IsTerminated() {
			t.Error("late ran after the downstream was told")
		}
	})
	if !ran {
		t.Fatal("late did not run for an entry with a downstream")
	}
	if !d.IsTerminated() {
		t.Error("the downstream was not told the upstream is gone")
	}

	alone := newTestTrackName("alone")
	r.AddUpstream(alone, &registry.UpstreamSub{ID: 2})
	r.RemoveUpstreamThen(alone, 2, func() { t.Error("late ran for an entry with no downstream") })

	// The downstreams the last upstream left are told once late returns,
	// though an upstream came back meanwhile. One that came meanwhile is not:
	// it waits for a publisher, or has one.
	for _, back := range []bool{false, true} {
		name := newTestTrackName(fmt.Sprintf("back %v", back))
		r.AddUpstream(name, &registry.UpstreamSub{ID: 3})
		first := registry.NewDownstreamSub(101, nil, nil, 0)
		r.AddDownstream(name, first)
		second := registry.NewDownstreamSub(102, nil, nil, 0)
		r.RemoveUpstreamThen(name, 3, func() {
			r.AddDownstream(name, second)
			if back {
				r.AddUpstream(name, &registry.UpstreamSub{ID: 4})
			}
		})
		if !first.IsTerminated() {
			t.Errorf("upstream back %v: the downstream the upstream left was not told", back)
		}
		if second.IsTerminated() {
			t.Errorf("upstream back %v: a downstream that came during the hold was told", back)
		}
	}

	// The last upstream going during a hold leaves the telling to the hold.
	for _, how := range []string{"RemoveUpstream", "RemoveSession"} {
		name := newTestTrackName("during " + how)
		other := new(session.Session)
		r.AddUpstream(name, &registry.UpstreamSub{ID: 5})
		r.AddUpstream(name, &registry.UpstreamSub{ID: 6, Session: other})
		d := registry.NewDownstreamSub(103, nil, nil, 0)
		r.AddDownstream(name, d)
		r.RemoveUpstreamThen(name, 5, func() {
			if how == "RemoveUpstream" {
				r.RemoveUpstream(name, 6)
			} else {
				r.RemoveSession(other)
			}
			if d.IsTerminated() {
				t.Errorf("%s during a hold told the downstream", how)
			}
		})
		if !d.IsTerminated() {
			t.Errorf("%s during a hold: the downstream was not told after it", how)
		}
	}
}

// TestTrackRegistry_RemoveSessionForgetsStreams: a session's stream tallies
// go with it, and only its own.
func TestTrackRegistry_RemoveSessionForgetsStreams(t *testing.T) {
	t.Parallel()
	r := registry.NewTrackRegistry()
	gone, stays := new(session.Session), new(session.Session)
	goneTally, staysTally := r.Streams(gone, 1), r.Streams(stays, 1)
	r.RemoveSession(gone)
	if r.Streams(gone, 1) == goneTally {
		t.Error("the removed session's tally stayed")
	}
	if r.Streams(stays, 1) != staysTally {
		t.Error("another session's tally went")
	}
}

// Upstreams that deliver under one binding share its tally: it goes with the
// last of them, and waits for nothing once two shared it, as their streams
// cannot be told apart (§3.1.3).
func TestTrackRegistry_SharedStreams(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := registry.NewTrackRegistry()
		r.HoldStreams(nil, 1)
		first := r.Streams(nil, 1)
		first.Taken()
		returned := make(chan struct{})
		go func() {
			first.Await(t.Context(), 2, nil)
			close(returned)
		}()
		synctest.Wait()
		select {
		case <-returned:
			t.Fatal("Await returned short of the Stream Count")
		default:
		}
		r.HoldStreams(nil, 1)
		synctest.Wait()
		select {
		case <-returned:
		default:
			t.Fatal("Await waits on a tally two upstreams share")
		}
		r.ForgetStreams(nil, 1)
		if r.Streams(nil, 1) != first {
			t.Fatal("the tally went with the first of two upstreams")
		}
		r.ForgetStreams(nil, 1)
		if r.Streams(nil, 1) == first {
			t.Fatal("the tally stayed after its last upstream")
		}
	})
}

// TestTrackRegistry_StreamsOutliveEntry: the streams an upstream delivers
// before it registers (§9.8) still count once it does, though the last
// downstream that left the entry meanwhile deleted it.
func TestTrackRegistry_StreamsOutliveEntry(t *testing.T) {
	t.Parallel()
	r := registry.NewTrackRegistry()
	name := newTestTrackName("outlive")
	sess := new(session.Session)
	d := registry.NewDownstreamSub(100, nil, nil, 0)
	r.AddDownstream(name, d)
	early := r.Streams(sess, 1)
	early.Taken()
	if _, _, deleted := r.RemoveDownstream(name, d.ID); !deleted {
		t.Fatal("the entry stayed")
	}
	r.GetOrCreate(name)
	if r.Streams(sess, 1) != early {
		t.Error("the early streams' tally went with the entry")
	}
}
