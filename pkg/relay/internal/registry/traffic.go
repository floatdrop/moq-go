package registry

import (
	"sync/atomic"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/session"
)

// Traffic outlives a removed leg but not the entry and its last writers.
// A writer need not hold on to the track cache to update the counters.
type Traffic struct {
	Epoch                                     uint64
	Start                                     time.Time
	Received, PayloadBytes                    atomic.Uint64
	Last                                      atomic.Int64 // nanoseconds since Start
	Queued, Dropped, StreamResets, SlowResets atomic.Uint64
}

// Receive counts a winning object. Concurrent subgroups may finish out of order.
func (t *Traffic) Receive(size uint64) {
	now := time.Since(t.Start).Nanoseconds()
	for last := t.Last.Load(); now > last; last = t.Last.Load() {
		if t.Last.CompareAndSwap(last, now) {
			break
		}
	}
	t.PayloadBytes.Add(size)
	t.Received.Add(1)
}

// CountDatagram charges a registered alias without recreating a released tally.
func (r *TrackRegistry) CountDatagram(sess *session.Session, binding uint64) {
	r.smu.Lock()
	t := r.streams[streamsKey{sess, binding}]
	r.smu.Unlock()
	if t != nil {
		t.Objects.Add(1)
	}
}

// Output counts the outcomes of a single downstream and of its track.
type Output struct {
	track                         *Traffic
	Queued, Dropped, StreamResets atomic.Uint64
}

func (o *Output) Queue() {
	o.Queued.Add(1)
	if o.track != nil {
		o.track.Queued.Add(1)
	}
}

func (o *Output) Drop() {
	o.Dropped.Add(1)
	if o.track != nil {
		o.track.Dropped.Add(1)
	}
}

func (o *Output) Reset() {
	o.StreamResets.Add(1)
	if o.track != nil {
		o.track.StreamResets.Add(1)
	}
}

func (o *Output) SlowReset() {
	if o.track != nil {
		o.track.SlowResets.Add(1)
	}
}
