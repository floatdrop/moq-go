package registry

import (
	"context"
	"maps"
	"math"
	"sync"
	"sync/atomic"

	"github.com/floatdrop/moq-go/pkg/moqt/session"
)

// streamsKey names an upstream's data streams: its session, and the binding
// of its Track Alias ([session.InboundTrack.Binding]).
type streamsKey struct {
	sess    *session.Session
	binding uint64
}

// StreamTally counts an upstream's data streams the relay takes for fanout,
// and those it is still forwarding, for its Stream Count (§9.9).
type StreamTally struct {
	Objects     atomic.Uint64 // accepted objects under this binding, including datagrams
	mu          sync.Mutex
	taken, open uint64
	// upstreams counts the upstreams [TrackRegistry.HoldStreams] added; shared
	// is set once two did.
	upstreams int
	shared    bool
	// changed is closed at the next change, made by a waiter.
	changed chan struct{}
}

// Streams is the tally of the data streams sess delivers under binding,
// created at the first call. It is the registry's, not an entry's: a
// binding names one track, and the streams that come before its upstream
// registers (§9.8) count, whatever becomes of the track's entry meanwhile.
func (r *TrackRegistry) Streams(sess *session.Session, binding uint64) *StreamTally {
	k := streamsKey{sess, binding}
	r.smu.Lock()
	defer r.smu.Unlock()
	t := r.streams[k]
	if t == nil {
		if r.streams == nil {
			r.streams = make(map[streamsKey]*StreamTally)
		}
		t = &StreamTally{}
		r.streams[k] = t
	}
	return t
}

// HoldStreams adds an upstream to the tally of the data streams sess
// delivers under binding, until [TrackRegistry.ForgetStreams]. Upstreams that
// share an alias, as subscriptions of one Track may (§3.1), share its
// binding.
func (r *TrackRegistry) HoldStreams(sess *session.Session, binding uint64) *StreamTally {
	t := r.Streams(sess, binding)
	t.mu.Lock()
	if t.upstreams++; t.upstreams > 1 {
		t.shared = true
		t.changedLocked()
	}
	t.mu.Unlock()
	return t
}

// ObjectCount returns no individual count for a binding shared by several upstreams.
func (t *StreamTally) ObjectCount() (objects uint64, shared bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.shared {
		return 0, true
	}
	return t.Objects.Load(), false
}

// ForgetStreams removes an upstream [TrackRegistry.HoldStreams] added. The
// tally goes with the last, or at once if none was added.
func (r *TrackRegistry) ForgetStreams(sess *session.Session, binding uint64) {
	k := streamsKey{sess, binding}
	r.smu.Lock()
	defer r.smu.Unlock()
	t := r.streams[k]
	if t == nil {
		return
	}
	t.mu.Lock()
	t.upstreams--
	last := t.upstreams <= 0
	t.mu.Unlock()
	if last {
		delete(r.streams, k)
	}
}

// forgetSessionStreams drops every tally of sess.
func (r *TrackRegistry) forgetSessionStreams(sess *session.Session) {
	r.smu.Lock()
	maps.DeleteFunc(r.streams, func(k streamsKey, _ *StreamTally) bool { return k.sess == sess })
	r.smu.Unlock()
}

// Taken records a stream the relay takes for fanout; [StreamTally.Forwarded]
// records its end.
func (t *StreamTally) Taken() {
	t.mu.Lock()
	t.taken++
	t.open++
	t.changedLocked()
	t.mu.Unlock()
}

// Forwarded records the end of a stream [StreamTally.Taken] recorded.
func (t *StreamTally) Forwarded() {
	t.mu.Lock()
	t.open--
	t.changedLocked()
	t.mu.Unlock()
}

// changedLocked wakes the waiters of [StreamTally.Await].
func (t *StreamTally) changedLocked() {
	if t.changed != nil {
		close(t.changed)
		t.changed = nil
	}
}

// Await waits until count streams were taken and each was forwarded, or
// until ctx ends or gone is closed. A count of 2^64-1, which the publisher
// was "unable to set", waits for ctx: "Subscribers SHOULD use a timeout or
// other mechanism to remove subscription state" then (§9.9). A tally two
// upstreams shared waits for nothing: an Object under their alias "could
// be for either Subscription" (§3.1.3), and the relay does not re-apply
// each subscription's filter to tell which (§3.1), so no count is theirs
// alone; §9.9's subscriber "MAY discard subscription state earlier".
func (t *StreamTally) Await(ctx context.Context, count uint64, gone <-chan struct{}) {
	for {
		t.mu.Lock()
		if t.shared || t.open == 0 && count != math.MaxUint64 && t.taken >= count {
			t.mu.Unlock()
			return
		}
		if t.changed == nil {
			t.changed = make(chan struct{})
		}
		changed := t.changed
		t.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return
		case <-gone:
			return
		}
	}
}
