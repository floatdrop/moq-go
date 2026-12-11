package session_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/session/sessiontest"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
)

// These tests pin the context bridges on the paths whose stream I/O is
// otherwise context-free: a peer that opens a stream but stalls mid-message
// must not wedge the call past ctx cancellation (for a relay, that wedge
// blocks the per-conn handler goroutine Stop needs to join).

// TestServerHandshakeCtxCancel: the "client" opens its control stream and
// writes a partial SETUP, then stalls — and never reads the server's SETUP
// either, so both handshake goroutines block. Cancelling ctx must unblock
// session.Server.
func TestServerHandshakeCtxCancel(t *testing.T) {
	t.Parallel()
	aConn, bConn := sessiontest.NewConnPair()

	// Misbehaving client: a lone byte that never becomes a full SETUP.
	ctrl, err := aConn.OpenUniStream()
	if err != nil {
		t.Fatalf("OpenUniStream: %v", err)
	}
	go func() { _, _ = ctrl.Write([]byte{0x01}) }()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := session.Server(ctx, bConn)
		done <- err
	}()

	time.Sleep(50 * time.Millisecond) // let the handshake block on I/O
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("session.Server returned nil after cancelled handshake")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("session.Server still blocked 2s after ctx cancellation")
	}
}

// TestAcceptRequestCtxCancel: the peer opens a bidi request stream and
// writes a partial first message. AcceptRequest has already accepted the
// stream and is blocked parsing; ctx cancellation must unblock it and
// surface ctx.Err().
func TestAcceptRequestCtxCancel(t *testing.T) {
	t.Parallel()
	_, bSess, aConn, _ := openPairWithConns(t)

	stream, err := aConn.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	go func() { _, _ = stream.Write([]byte{0x01}) }()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := bSess.AcceptRequest(ctx)
		done <- err
	}()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("AcceptRequest: got %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AcceptRequest still blocked 2s after ctx cancellation")
	}
}

// TestAcceptDataStreamCtxCancel: the peer opens a uni data stream and writes
// a partial header. AcceptDataStream is blocked reading it; ctx cancellation
// must unblock it and surface ctx.Err().
func TestAcceptDataStreamCtxCancel(t *testing.T) {
	t.Parallel()
	_, bSess, aConn, _ := openPairWithConns(t)

	stream, err := aConn.OpenUniStream()
	if err != nil {
		t.Fatalf("OpenUniStream: %v", err)
	}
	// 0x05 is the FETCH_HEADER type (§11.4.1); the Request ID that must
	// follow never arrives.
	go func() { _, _ = stream.Write([]byte{0x05}) }()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := bSess.AcceptDataStream(ctx)
		done <- err
	}()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("AcceptDataStream: got %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AcceptDataStream still blocked 2s after ctx cancellation")
	}
}

// TestSessionErrPublishedBeforeDone pins the <-Done(); Err() contract: the
// close cause is visible (and race-free under -race) the moment Done fires,
// and carries the actual §12.2 code and reason — not the transport close
// result, which is nil in the common case.
func TestSessionErrPublishedBeforeDone(t *testing.T) {
	t.Parallel()
	_, bSess := openPair(t)

	go bSess.Close(0x3 /* PROTOCOL_VIOLATION */, "test cause")

	<-bSess.Done()
	err := bSess.Err()
	if err == nil {
		t.Fatal("Err() = nil after non-clean close, want the close cause")
	}
	var closed *session.ClosedError
	if !errors.As(err, &closed) {
		t.Fatalf("Err() = %T, want *ClosedError", err)
	}
	if closed.Code != 0x3 || closed.Reason != "test cause" {
		t.Fatalf("cause = %#x %q, want 0x3 %q", uint64(closed.Code), closed.Reason, "test cause")
	}
}

// openBufferedPair is openPair over streams whose writes do not wait for the
// peer's reads, so a request goes out whether or not the peer accepts it.
func openBufferedPair(t *testing.T) (client, server *session.Session) {
	t.Helper()
	clientConn, serverConn := sessiontest.NewConnPairBuffered(1 << 16)
	return openSessions(t, clientConn, serverConn, nil, nil)
}

// doneCtx returns a context that is already cancelled.
func doneCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	return ctx
}

// TestDoneCtxSendsNoRequest: a request whose ctx is done before the call
// fails with ctx.Err() and sends nothing, on every opener. Were it sent, the
// peer could answer it before the cancellation resets the read, and the call
// would succeed. The peer's first request is the one sent after it, with the
// first Request ID.
func TestDoneCtxSendsNoRequest(t *testing.T) {
	t.Parallel()
	ns := wire.TrackNamespace{[]byte("ns")}
	for _, tc := range []struct {
		name string
		open func(ctx context.Context, s *session.Session) error
	}{
		{"SUBSCRIBE", func(ctx context.Context, s *session.Session) error {
			_, err := s.Subscribe(ctx, &message.Subscribe{Namespace: ns, Name: []byte("t")})
			return err
		}},
		{"FETCH", func(ctx context.Context, s *session.Session) error {
			_, err := s.Fetch(ctx, &message.Fetch{Namespace: ns, Name: []byte("t")})
			return err
		}},
		{"PUBLISH", func(ctx context.Context, s *session.Session) error {
			_, err := s.Publish(ctx, &message.Publish{Namespace: ns, Name: []byte("t"), TrackAlias: 1})
			return err
		}},
		{"PUBLISH_NAMESPACE", func(ctx context.Context, s *session.Session) error {
			_, err := s.PublishNamespace(ctx, &message.PublishNamespace{Namespace: ns})
			return err
		}},
		{"SUBSCRIBE_NAMESPACE", func(ctx context.Context, s *session.Session) error {
			_, err := s.SubscribeNamespace(ctx, &message.SubscribeNamespace{TrackNamespacePrefix: ns})
			return err
		}},
		{"SUBSCRIBE_TRACKS", func(ctx context.Context, s *session.Session) error {
			_, err := s.SubscribeTracks(ctx, &message.SubscribeTracks{TrackNamespacePrefix: ns})
			return err
		}},
		{"TRACK_STATUS", func(ctx context.Context, s *session.Session) error {
			_, err := s.TrackStatus(ctx, &message.TrackStatus{Namespace: ns, Name: []byte("t")})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cli, srv := openBufferedPair(t)
			if err := tc.open(doneCtx(t), cli); !errors.Is(err, context.Canceled) {
				t.Fatalf("%s with a done ctx: %v, want context.Canceled", tc.name, err)
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() {
				_, _ = cli.TrackStatus(ctx, &message.TrackStatus{Namespace: ns, Name: []byte("after")})
			}()
			r, err := srv.AcceptRequest(t.Context())
			if err != nil {
				t.Fatalf("AcceptRequest: %v", err)
			}
			ts, ok := r.First.(*message.TrackStatus)
			if !ok || string(ts.Name) != "after" {
				t.Fatalf("the peer's first request: %#v, want the TRACK_STATUS sent after", r.First)
			}
			if ts.RequestID != 0 {
				t.Errorf("its Request ID: %d, want 0", ts.RequestID)
			}
		})
	}
}

// TestDoneCtxSendsNoUpdate: a REQUEST_UPDATE whose ctx is done before the
// call fails with ctx.Err() and is not sent, read by the update itself or
// through the stream's broker. The peer's first message after the response is
// the update sent after it.
func TestDoneCtxSendsNoUpdate(t *testing.T) {
	t.Parallel()
	for _, broker := range []bool{false, true} {
		t.Run(map[bool]string{false: "UpdateRequest", true: "RequestBroker.Update"}[broker], func(t *testing.T) {
			t.Parallel()
			cli, srv := openBufferedPair(t)
			got := make(chan message.Message, 1)
			go func() {
				r, err := srv.AcceptRequest(t.Context())
				if err != nil {
					return
				}
				if err := r.Reply(&message.SubscribeOK{TrackAlias: 1}); err != nil {
					return
				}
				m, err := message.Parse(r.Stream)
				if err != nil {
					return
				}
				got <- m
			}()
			sub, err := cli.Subscribe(t.Context(), &message.Subscribe{
				Namespace: wire.TrackNamespace{[]byte("ns")},
				Name:      []byte("t"),
			})
			if err != nil {
				t.Fatalf("Subscribe: %v", err)
			}
			if broker {
				_ = sub.Broker()
			}
			if _, err := sub.Update(doneCtx(t), nil); !errors.Is(err, context.Canceled) {
				t.Fatalf("Update with a done ctx: %v, want context.Canceled", err)
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			after := message.Parameters{message.SubscriberPriorityParam(7)}
			go func() { _, _ = sub.Update(ctx, after) }()
			select {
			case m := <-got:
				upd, ok := m.(*message.RequestUpdate)
				if !ok || !reflect.DeepEqual(upd.Parameters, after) {
					t.Fatalf("the peer's first update: %#v, want the one sent after", m)
				}
				if upd.RequestID != 2 { // the SUBSCRIBE took 0
					t.Errorf("its Request ID: %d, want 2", upd.RequestID)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("the peer got no REQUEST_UPDATE")
			}
		})
	}
}

// TestDoneCtxFailsAnsweredRead: a response read whose ctx is done before it
// starts fails with ctx.Err(), though the answer is already there to read.
func TestDoneCtxFailsAnsweredRead(t *testing.T) {
	t.Parallel()
	cli, srv := openBufferedPair(t)
	stream, err := cli.OpenPublish(&message.Publish{
		Namespace:  wire.TrackNamespace{[]byte("ns")},
		Name:       []byte("t"),
		TrackAlias: 1,
	})
	if err != nil {
		t.Fatalf("OpenPublish: %v", err)
	}
	r, err := srv.AcceptRequest(t.Context())
	if err != nil {
		t.Fatalf("AcceptRequest: %v", err)
	}
	if err := r.Reply(&message.RequestOK{}); err != nil {
		t.Fatalf("Reply: %v", err)
	}
	if _, err := cli.AwaitPublishOK(doneCtx(t), stream); !errors.Is(err, context.Canceled) {
		t.Fatalf("AwaitPublishOK with a done ctx: %v, want context.Canceled", err)
	}
}
