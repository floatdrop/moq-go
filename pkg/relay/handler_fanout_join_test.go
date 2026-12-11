package relay

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/session/sessiontest"
	"github.com/floatdrop/moq-go/pkg/relay/internal/registry"
)

// newWedgeableWriter builds a subgroupWriter targeting cli with a short join
// deadline, mirroring openWriterForSub's wiring.
func newWedgeableWriter(t *testing.T, cli *session.Session) *subgroupWriter {
	t.Helper()
	ioCtx, cancelIO := context.WithCancel(t.Context())
	sub := registry.NewDownstreamSub(1, cli, nil, 42)
	return &subgroupWriter{
		sub:        sub,
		ctx:        ioCtx,
		cancelIO:   cancelIO,
		unwatchSub: context.AfterFunc(sub.Cancelled(), cancelIO),
		hdr: message.SubgroupHeader{
			SubgroupIDMode: message.SubgroupIDImplicitZero,
			TrackAlias:     42,
		},
		inbox: make(chan fwdObject, 4),
		done:  make(chan struct{}),
		log:   slog.Default(),
		// Long enough that a scheduler hiccup between publish and dequeue
		// cannot trip the §5.2 lag check instead (which would end the writer
		// without exercising the join escalation under test).
		maxLag:  time.Second,
		metrics: NopMetrics{},
	}
}

// joinOrFatal runs joinWriters and fails the test if it is held hostage.
func joinOrFatal(t *testing.T, w *subgroupWriter) {
	t.Helper()
	joined := make(chan struct{})
	go func() {
		joinWriters([]*subgroupWriter{w})
		close(joined)
	}()
	select {
	case <-joined:
	case <-time.After(5 * time.Second):
		t.Fatal("join held hostage by a wedged writer (stream I/O was not cancelled)")
	}
}

// TestSubgroupWriter_JoinUnwedgesBlockedWrite: joinWriters cancels a writer
// wedged in a stream write after its deadline, whether blocked on the
// SUBGROUP_HEADER (stream never accepted) or on an Object (never read).
func TestSubgroupWriter_JoinUnwedgesBlockedWrite(t *testing.T) {
	t.Parallel()

	t.Run("wedged in header write", func(t *testing.T) {
		t.Parallel()
		cli, _ := sessiontest.NewSessionPair(t) // peer never accepts the stream
		w := newWedgeableWriter(t, cli)
		go w.run()

		w.publish(fwdObject{
			obj:   &message.SubgroupObject{Payload: []byte("x")},
			absID: 0,
			first: true,
		})
		w.close(false, 0)
		joinOrFatal(t, w)
	})

	t.Run("wedged in object write", func(t *testing.T) {
		t.Parallel()
		cli, srv := sessiontest.NewSessionPair(t)
		// Accept the data stream so the header write completes, then never
		// read an object: the writer wedges in WriteObject and only the
		// per-stream ctx→Cancel bridge can unblock it.
		accepted := make(chan struct{})
		go func() {
			if _, err := srv.AcceptDataStream(t.Context()); err == nil {
				close(accepted)
			}
		}()

		w := newWedgeableWriter(t, cli)
		go w.run()

		// Enough payload to exhaust any pipe buffering.
		w.publish(fwdObject{
			obj:   &message.SubgroupObject{Payload: make([]byte, 1<<16)},
			absID: 0,
			first: true,
		})
		select {
		case <-accepted:
		case <-time.After(2 * time.Second):
			t.Fatal("peer never saw the SUBGROUP_HEADER")
		}
		w.close(false, 0)
		joinOrFatal(t, w)
	})
}

// TestSubgroupWriterSet_AwaitFedStarted: a contributor leaving a Subgroup
// others still feed waits for the first open of the writers it was given
// Objects for, not for one given none, nor for a subscriber without one.
func TestSubgroupWriterSet_AwaitFedStarted(t *testing.T) {
	t.Parallel()
	unfed := &subgroupWriter{started: make(chan struct{})}
	fed := &subgroupWriter{started: make(chan struct{})}
	close(fed.started)
	set := &subgroupWriterSet{writers: map[*registry.DownstreamSub]*subgroupWriter{
		new(registry.DownstreamSub): nil,
		new(registry.DownstreamSub): unfed,
		new(registry.DownstreamSub): fed,
	}}
	waited := make(chan struct{})
	go func() {
		defer close(waited)
		awaitStarted(set.fedWriters())
	}()
	select {
	case <-waited:
	case <-time.After(time.Second):
		t.Fatal("waited for a writer given no Object")
	}
}
