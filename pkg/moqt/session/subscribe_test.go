package session_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
)

// TestSubscribeRoundTrip exercises the full SUBSCRIBE flow:
//
//  1. Client calls Session.Subscribe → sends SUBSCRIBE on a bidi stream.
//  2. Server accepts the request, verifies the first message, replies SUBSCRIBE_OK.
//  3. Client receives the open stream and the parsed SUBSCRIBE_OK.
func TestSubscribeRoundTrip(t *testing.T) {
	cli, srv := openPair(t)
	ctx := t.Context()

	ns := wire.TrackNamespace{[]byte("example.com"), []byte("live")}
	req := &message.Subscribe{
		Namespace: ns,
		Name:      []byte("video"),
	}

	wantOK := &message.SubscribeOK{
		TrackAlias: 7,
	}

	var (
		wg        sync.WaitGroup
		serverErr error
		clientErr error
		gotOK     *message.SubscribeOK
	)

	// Server: accept SUBSCRIBE, verify fields, reply SUBSCRIBE_OK.
	wg.Go(func() {
		r, err := srv.AcceptRequest(ctx)
		if err != nil {
			serverErr = err
			return
		}
		sub, ok := r.First.(*message.Subscribe)
		if !ok {
			serverErr = errors.New("server: expected *message.Subscribe, got " + r.First.Type().String())
			return
		}
		if sub.RequestID != 0 {
			serverErr = errors.New("server: unexpected RequestID")
			return
		}
		if string(sub.Name) != string(req.Name) {
			serverErr = errors.New("server: Name mismatch")
			return
		}
		serverErr = r.Reply(wantOK)
	})

	// Client: call Subscribe, check result.
	wg.Go(func() {
		stream, err := cli.Subscribe(ctx, req)
		if err != nil {
			clientErr = err
			return
		}
		defer stream.Close()
		gotOK = stream.OK
	})

	wg.Wait()

	if serverErr != nil {
		t.Fatalf("server: %v", serverErr)
	}
	if clientErr != nil {
		t.Fatalf("client Subscribe: %v", clientErr)
	}
	if gotOK == nil {
		t.Fatal("gotOK is nil")
	}
	if gotOK.TrackAlias != wantOK.TrackAlias {
		t.Errorf("SubscribeOK.TrackAlias = %d, want %d", gotOK.TrackAlias, wantOK.TrackAlias)
	}
}

// TestSubscribeRejected verifies that Session.Subscribe returns a
// *RequestRejectedError when the server replies with REQUEST_ERROR.
func TestSubscribeRejected(t *testing.T) {
	cli, srv := openPair(t)
	ctx := t.Context()

	var wg sync.WaitGroup

	wg.Go(func() {
		r, err := srv.AcceptRequest(ctx)
		if err != nil {
			return
		}
		_ = r.RejectError(moqt.RequestDoesNotExist, "track not found")
	})

	wg.Go(func() {
		_, err := cli.Subscribe(ctx, &message.Subscribe{
			Namespace: wire.TrackNamespace{[]byte("ns")},
			Name:      []byte("missing"),
		})
		var rejected *session.RequestRejectedError
		if !errors.As(err, &rejected) {
			t.Errorf("Subscribe error = %v (%T), want *session.RequestRejectedError", err, err)
			return
		}
		if rejected.Code != moqt.RequestDoesNotExist {
			t.Errorf("Code = %v, want RequestDoesNotExist", rejected.Code)
		}
	})

	wg.Wait()
}

// TestSubscribeRequestIDIncrement verifies that successive Subscribe calls
// allocate monotonically increasing even Request IDs on the client side.
func TestSubscribeRequestIDIncrement(t *testing.T) {
	cli, srv := openPair(t)
	ctx := t.Context()

	var (
		wg      sync.WaitGroup
		ids     [2]uint64
		srvErrs [2]error
	)

	// Server goroutine: accept two requests and record their IDs.
	wg.Go(func() {
		for i := range 2 {
			r, err := srv.AcceptRequest(ctx)
			if err != nil {
				srvErrs[i] = err
				return
			}
			sub, ok := r.First.(*message.Subscribe)
			if !ok {
				srvErrs[i] = errors.New("expected *message.Subscribe")
				return
			}
			ids[i] = sub.RequestID
			_ = r.Reply(&message.SubscribeOK{TrackAlias: uint64(i)})
		}
	})

	// Client: two sequential Subscribe calls.
	wg.Go(func() {
		for range 2 {
			stream, err := cli.Subscribe(ctx, &message.Subscribe{
				Namespace: wire.TrackNamespace{[]byte("ns")},
				Name:      []byte("track"),
			})
			if err != nil {
				return
			}
			_ = stream.Close()
		}
	})

	wg.Wait()

	for i, err := range srvErrs {
		if err != nil {
			t.Fatalf("server request %d: %v", i, err)
		}
	}
	if ids[0] != 0 {
		t.Errorf("first RequestID = %d, want 0", ids[0])
	}
	if ids[1] != 2 {
		t.Errorf("second RequestID = %d, want 2", ids[1])
	}
}

// TestSubscribe_ContextCancelUnblocksResponseWait verifies that cancelling the
// ctx unblocks an awaiting request method even though message.Parse reads from
// a context-free io.Reader. The server accepts the SUBSCRIBE but never replies,
// so Subscribe blocks in readResponse; the context.AfterFunc hook resets the
// read side on cancel and the call returns ctx.Err() (wrapped as context.Canceled).
func TestSubscribe_ContextCancelUnblocksResponseWait(t *testing.T) {
	t.Parallel()
	client, server := openPairWithLimits(t, -1)

	// Server accepts the request and holds it open without ever replying.
	accepted := make(chan struct{})
	var srvWG sync.WaitGroup
	srvWG.Go(func() {
		defer close(accepted)
		// AcceptRequest reads the SUBSCRIBE (which unblocks the client's write);
		// we then deliberately never send SUBSCRIBE_OK / REQUEST_ERROR.
		_, _ = server.AcceptRequest(t.Context())
	})

	ctx, cancel := context.WithCancel(context.Background())

	type result struct {
		err error
	}
	resCh := make(chan result, 1)
	go func() {
		_, err := client.Subscribe(ctx, &message.Subscribe{
			Namespace: wire.TrackNamespace{[]byte("video")},
			Name:      []byte("cam1"),
		})
		resCh <- result{err: err}
	}()

	// Cancelling once the SUBSCRIBE is sent (a ctx done before the call sends
	// nothing) makes the blocked response read return; the call must surface
	// context.Canceled rather than hang.
	<-accepted
	cancel()

	select {
	case res := <-resCh:
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("Subscribe err = %v, want context.Canceled", res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Subscribe did not return after ctx cancel")
	}
	srvWG.Wait()
}

// ---------------------------------------------------------------------------
// Duplicate Track Alias detection (§3.1.3)
// ---------------------------------------------------------------------------

// TestRegisterInboundTrackAlias verifies the Session.RegisterInboundTrackAlias
// method directly: same alias + same track is counted (§3.1 lets concurrent
// subscriptions to one Track share an alias), and stays registered until each
// registration is released; same alias + different track closes the session
// with DUPLICATE_TRACK_ALIAS and returns *ErrDuplicateTrackAlias (§3.1.3).
func TestRegisterInboundTrackAlias(t *testing.T) {
	cli, _ := openPair(t)

	keyA := track.NewKey(wire.TrackNamespace{[]byte("ns")}, []byte("trackA"))
	keyB := track.NewKey(wire.TrackNamespace{[]byte("ns")}, []byte("trackB"))

	// First registration succeeds.
	if err := cli.RegisterInboundTrackAlias(42, keyA); err != nil {
		t.Fatalf("first register: %v", err)
	}

	// A second registration with the same key succeeds, and is counted.
	if err := cli.RegisterInboundTrackAlias(42, keyA); err != nil {
		t.Fatalf("second register: %v", err)
	}

	// Different alias, same track → fine (multiple aliases can point to the same track).
	if err := cli.RegisterInboundTrackAlias(99, keyA); err != nil {
		t.Fatalf("different alias same track: %v", err)
	}

	// Releasing one of the two registrations keeps alias 42 bound to keyA...
	cli.UnregisterInboundTrackAlias(42)
	if key, ok := cli.LookupInboundTrackAlias(42); !ok || key != keyA {
		t.Fatalf("after one of two releases: Lookup(42) = (%v, %v), want keyA", key, ok)
	}
	// ...and releasing the other frees it for a different track.
	cli.UnregisterInboundTrackAlias(42)
	if _, ok := cli.LookupInboundTrackAlias(42); ok {
		t.Fatal("alias 42 still registered after both releases")
	}
	if err := cli.RegisterInboundTrackAlias(42, keyB); err != nil {
		t.Fatalf("register after unregister: %v", err)
	}

	// Unregistering a non-existent alias is a no-op.
	cli.UnregisterInboundTrackAlias(12345)

	// Same alias, different track → DUPLICATE_TRACK_ALIAS.
	err := cli.RegisterInboundTrackAlias(99, keyB)
	dupErr, ok := errors.AsType[*session.ErrDuplicateTrackAlias](err)
	if !ok {
		t.Fatalf("register different track: error = %v (%T), want *session.ErrDuplicateTrackAlias", err, err)
	}
	if dupErr.Alias != 99 {
		t.Errorf("Alias = %d, want 99", dupErr.Alias)
	}
	requireClosedCode(t, cli, moqt.SessionDuplicateTrackAlias)
}

// TestHoldInboundTrackAlias: a held alias stays bound to its track past its
// last registration's release, until the hold ends or a registration binds
// it again, for its track or another, without closing the session: only an
// Established subscription's alias is DUPLICATE_TRACK_ALIAS (§3.1.3). Each
// binding is numbered: one shared by registrations of a track, held or not,
// since an Object under the alias "could be for either Subscription"
// (§3.1.3); a new one for a registration after the alias was released, or of
// another track while it was only held.
func TestHoldInboundTrackAlias(t *testing.T) {
	cli, _ := openPair(t)
	keyA := track.NewKey(wire.TrackNamespace{[]byte("ns")}, []byte("trackA"))
	keyB := track.NewKey(wire.TrackNamespace{[]byte("ns")}, []byte("trackB"))
	bound := func(alias uint64) (session.InboundTrack, bool) {
		t.Helper()
		return cli.LookupInboundTrack(alias)
	}
	register := func(alias uint64, key track.Key) session.InboundTrack {
		t.Helper()
		if err := cli.RegisterInboundTrackAlias(alias, key); err != nil {
			t.Fatalf("register %d: %v", alias, err)
		}
		in, _ := bound(alias)
		return in
	}

	nothing := cli.HoldInboundTrackAlias(1)
	if _, ok := bound(1); ok {
		t.Fatal("holding an alias not registered bound it")
	}
	nothing()

	first := register(1, keyA)
	if again := register(1, keyA); again.Binding != first.Binding {
		t.Errorf("a second registration of the track bound alias 1 anew: %d, want %d", again.Binding, first.Binding)
	}
	release := cli.HoldInboundTrackAlias(1)
	cli.UnregisterInboundTrackAlias(1)
	cli.UnregisterInboundTrackAlias(1)
	if in, ok := bound(1); !ok || in.Binding != first.Binding {
		t.Fatalf("a held alias, released: Lookup = (%+v, %v), want binding %d", in, ok, first.Binding)
	}
	release()
	if _, ok := bound(1); ok {
		t.Fatal("alias 1 still bound once its hold ended")
	}

	for _, key := range []track.Key{keyA, keyB} {
		old := register(2, keyA)
		release := cli.HoldInboundTrackAlias(2)
		cli.UnregisterInboundTrackAlias(2)
		renewed := register(2, key)
		if same := key == keyA; (renewed.Binding == old.Binding) != same || renewed.Key != key {
			t.Errorf("a held alias of %v registered for %v: %+v, old binding %d", keyA, key, renewed, old.Binding)
		}
		renewedHeld := cli.HoldInboundTrackAlias(2)
		cli.UnregisterInboundTrackAlias(2)
		release()
		if in, ok := bound(2); !ok || in.Binding != renewed.Binding {
			t.Errorf("the old hold's end unbound the new binding, held: (%+v, %v)", in, ok)
		}
		renewedHeld()
		if _, ok := bound(2); ok {
			t.Error("alias 2 still bound once the new binding's hold ended")
		}
	}
	select {
	case <-cli.Done():
		t.Fatal("binding a held alias anew closed the session")
	default:
	}

	// A held alias still registered is still an Established subscription's.
	register(3, keyA)
	defer cli.HoldInboundTrackAlias(3)()
	err := cli.RegisterInboundTrackAlias(3, keyB)
	if _, ok := errors.AsType[*session.ErrDuplicateTrackAlias](err); !ok {
		t.Fatal("a registered alias, held too, was bound to another track")
	}
	requireClosedCode(t, cli, moqt.SessionDuplicateTrackAlias)
}

// TestDuplicateTrackAliasCloses: a SUBSCRIBE_OK or PUBLISH that reuses the
// Track Alias of a different Track with an Established subscription closes the
// session with DUPLICATE_TRACK_ALIAS (§3.1.3), whichever message bound it
// first.
func TestDuplicateTrackAliasCloses(t *testing.T) {
	const alias = uint64(7)
	ns := wire.TrackNamespace{[]byte("ns")}

	// subscribe has srv answer cli's SUBSCRIBE to name with alias, and
	// returns cli's result.
	subscribe := func(t *testing.T, cli, srv *session.Session, name string) error {
		t.Helper()
		go func() {
			if r, err := srv.AcceptRequest(t.Context()); err == nil {
				_ = r.Reply(&message.SubscribeOK{TrackAlias: alias})
			}
		}()
		_, err := cli.Subscribe(t.Context(), &message.Subscribe{Namespace: ns, Name: []byte(name)})
		return err
	}
	// publish has srv PUBLISH name to cli with alias, and returns cli's
	// AcceptPublish result.
	publish := func(t *testing.T, cli, srv *session.Session, name string) error {
		t.Helper()
		go func() {
			_, _ = srv.Publish(t.Context(), &message.Publish{Namespace: ns, Name: []byte(name), TrackAlias: alias})
		}()
		r, err := cli.AcceptRequest(t.Context())
		if err != nil {
			return err
		}
		_, err = r.AcceptPublish()
		return err
	}

	for _, tc := range []struct {
		name          string
		first, second func(t *testing.T, cli, srv *session.Session, name string) error
	}{
		{"SUBSCRIBE_OK after SUBSCRIBE_OK", subscribe, subscribe},
		{"PUBLISH after PUBLISH", publish, publish},
		{"PUBLISH after SUBSCRIBE_OK", subscribe, publish},
		{"SUBSCRIBE_OK after PUBLISH", publish, subscribe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli, srv := openPair(t)
			if err := tc.first(t, cli, srv, "trackA"); err != nil {
				t.Fatalf("first: %v", err)
			}
			err := tc.second(t, cli, srv, "trackB")
			if dupErr, ok := errors.AsType[*session.ErrDuplicateTrackAlias](err); !ok || dupErr.Alias != alias {
				t.Fatalf("second: error = %v (%T), want *session.ErrDuplicateTrackAlias for %d", err, err, alias)
			}
			requireClosedCode(t, cli, moqt.SessionDuplicateTrackAlias)
		})
	}
}

// aliasHandle is the receiving side of a subscription: a [session.Subscription]
// or a [session.IncomingPublication].
type aliasHandle interface {
	io.Reader
	Close() error
	Broker() *session.RequestBroker
}

// finishPublication has pub end with PUBLISH_DONE and FIN, and h consume them:
// through its broker when served, else by reading h itself.
func finishPublication(t *testing.T, h aliasHandle, pub *session.Publication, served bool) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- pub.Done(moqt.PublishDoneTrackEnded, "") }()
	var err error
	if served {
		err = h.Broker().Serve(t.Context(), nil)
	} else {
		for err == nil {
			_, err = message.Parse(h)
		}
		if errors.Is(err, io.EOF) {
			err = nil
		}
	}
	if err != nil {
		t.Fatalf("consuming PUBLISH_DONE and FIN: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Done: %v", err)
	}
}

// establishOnAlias establishes a subscription to ns/name whose publisher, srv,
// assigns alias: cli's SUBSCRIBE answered with SUBSCRIBE_OK, or srv's PUBLISH
// accepted by cli. It returns both ends.
func establishOnAlias(
	t *testing.T, cli, srv *session.Session, viaPublish bool, name string, alias uint64,
) (aliasHandle, *session.Publication) {
	t.Helper()
	ns := wire.TrackNamespace{[]byte("ns")}
	pubs := make(chan *session.Publication, 1)
	if viaPublish {
		go func() {
			p, err := srv.Publish(t.Context(), &message.Publish{Namespace: ns, Name: []byte(name), TrackAlias: alias})
			if err != nil {
				t.Errorf("Publish: %v", err)
			}
			pubs <- p
		}()
		r, err := cli.AcceptRequest(t.Context())
		if err != nil {
			t.Fatalf("AcceptRequest: %v", err)
		}
		in, err := r.AcceptPublish()
		if err != nil {
			t.Fatalf("AcceptPublish: %v", err)
		}
		return in, <-pubs
	}
	go func() {
		r, err := srv.AcceptRequest(t.Context())
		if err != nil {
			t.Errorf("AcceptRequest: %v", err)
			pubs <- nil
			return
		}
		p, err := r.AcceptSubscribe(&message.SubscribeOK{TrackAlias: alias})
		if err != nil {
			t.Errorf("AcceptSubscribe: %v", err)
		}
		pubs <- p
	}()
	sub, err := cli.Subscribe(t.Context(), &message.Subscribe{Namespace: ns, Name: []byte(name)})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	return sub, <-pubs
}

// TestAliasReleasedWhenTerminated: a Subscription or IncomingPublication
// releases its Track Alias once the subscription is Terminated (§3.1), so the
// publisher may then use it for a different Track (§3.1.3) without the session
// closing with DUPLICATE_TRACK_ALIAS.
func TestAliasReleasedWhenTerminated(t *testing.T) {
	const alias = uint64(7)
	for _, tc := range []struct {
		name      string
		terminate func(t *testing.T, h aliasHandle, pub *session.Publication)
	}{
		{"subscriber Close", func(_ *testing.T, h aliasHandle, _ *session.Publication) { _ = h.Close() }},
		{"subscriber Broker Close", func(_ *testing.T, h aliasHandle, _ *session.Publication) {
			h.Broker().Close(moqt.StreamResetCancelled)
		}},
		{"PUBLISH_DONE and FIN, served", func(t *testing.T, h aliasHandle, pub *session.Publication) {
			finishPublication(t, h, pub, true)
		}},
		{"PUBLISH_DONE and FIN, read", func(t *testing.T, h aliasHandle, pub *session.Publication) {
			finishPublication(t, h, pub, false)
		}},
		{"Serve cancelled", func(t *testing.T, h aliasHandle, _ *session.Publication) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			_ = h.Broker().Serve(ctx, nil)
		}},
	} {
		for _, viaPublish := range []bool{false, true} {
			name := tc.name + ", SUBSCRIBE_OK"
			if viaPublish {
				name = tc.name + ", PUBLISH"
			}
			t.Run(name, func(t *testing.T) {
				cli, srv := openPair(t)
				h, pub := establishOnAlias(t, cli, srv, viaPublish, "trackA", alias)
				tc.terminate(t, h, pub)

				establishOnAlias(t, cli, srv, false, "trackB", alias)
				if err := cli.Err(); err != nil {
					t.Fatalf("reusing a Terminated subscription's alias closed the session: %v", err)
				}
			})
		}
	}
}

// TestCloseAfterPublisherFinFINs: once the publisher has ended the
// subscription with PUBLISH_DONE and its FIN, Close FINs this side rather than
// resetting it (§6.4.2.2: the requester SHOULD FIN), whether the FIN was read
// through the handle or by its broker.
func TestCloseAfterPublisherFinFINs(t *testing.T) {
	for _, served := range []bool{false, true} {
		for _, viaPublish := range []bool{false, true} {
			t.Run(fmt.Sprintf("served=%v publish=%v", served, viaPublish), func(t *testing.T) {
				cli, srv := openPair(t)
				h, pub := establishOnAlias(t, cli, srv, viaPublish, "trackA", 7)
				finishPublication(t, h, pub, served)
				if err := h.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				if _, err := message.Parse(pub); !errors.Is(err, io.EOF) {
					t.Fatalf("publisher read after Close: %v, want io.EOF (a FIN)", err)
				}
			})
		}
	}
}

// TestAcceptPublishWriteFailureReleasesAlias: a PUBLISH whose REQUEST_OK
// cannot be written never becomes Established (§3.1), so its alias is free for
// a different Track (§3.1.3).
func TestAcceptPublishWriteFailureReleasesAlias(t *testing.T) {
	const alias = uint64(7)
	cli, srv := openPair(t)
	streams := make(chan session.Stream, 1)
	go func() {
		stream, err := srv.OpenPublish(&message.Publish{
			Namespace: wire.TrackNamespace{[]byte("ns")}, Name: []byte("trackA"), TrackAlias: alias,
		})
		if err != nil {
			t.Errorf("OpenPublish: %v", err)
		}
		streams <- stream
	}()
	r, err := cli.AcceptRequest(t.Context())
	if err != nil {
		t.Fatalf("AcceptRequest: %v", err)
	}
	(<-streams).CancelRead(uint64(moqt.StreamResetCancelled))
	if _, err := r.AcceptPublish(); err == nil {
		t.Fatal("AcceptPublish wrote REQUEST_OK to a stream the publisher stopped reading")
	}

	establishOnAlias(t, cli, srv, false, "trackB", alias)
	if err := cli.Err(); err != nil {
		t.Fatalf("reusing the alias of a PUBLISH never accepted closed the session: %v", err)
	}
}

// TestAliasReleasedOncePerSubscription: two subscriptions to one Track share an
// alias (§3.1). Terminating one twice releases only its own registration, so
// the other keeps the alias Established and a different Track reusing it still
// closes the session (§3.1.3).
func TestAliasReleasedOncePerSubscription(t *testing.T) {
	const alias = uint64(7)
	cli, srv := openPair(t)
	first, _ := establishOnAlias(t, cli, srv, false, "trackA", alias)
	establishOnAlias(t, cli, srv, false, "trackA", alias)

	_ = first.Close()
	first.Broker().Close(moqt.StreamResetCancelled)
	_ = first.Broker().Serve(t.Context(), nil)

	go func() {
		if r, err := srv.AcceptRequest(t.Context()); err == nil {
			_ = r.Reply(&message.SubscribeOK{TrackAlias: alias})
		}
	}()
	_, _ = cli.Subscribe(t.Context(), &message.Subscribe{
		Namespace: wire.TrackNamespace{[]byte("ns")}, Name: []byte("trackB"),
	})
	requireClosedCode(t, cli, moqt.SessionDuplicateTrackAlias)
}

// TestSubscribeSameTrackAliasShared verifies that subscribing to the same
// track twice with the same alias succeeds: §3.1 lets concurrent
// subscriptions to one Track share an alias.
func TestSubscribeSameTrackAliasShared(t *testing.T) {
	cli, srv := openPair(t)
	ctx := t.Context()

	const alias = uint64(5)
	ns := wire.TrackNamespace{[]byte("ns")}
	name := []byte("track")

	for i := range 2 {
		var (
			wg     sync.WaitGroup
			srvErr error
			cliErr error
		)
		wg.Go(func() {
			r, err := srv.AcceptRequest(ctx)
			if err != nil {
				srvErr = err
				return
			}
			srvErr = r.Reply(&message.SubscribeOK{TrackAlias: alias})
		})
		wg.Go(func() {
			stream, err := cli.Subscribe(ctx, &message.Subscribe{
				Namespace: ns,
				Name:      name,
			})
			if err != nil {
				cliErr = err
				return
			}
			_ = stream.Close()
		})
		wg.Wait()
		if srvErr != nil {
			t.Fatalf("iteration %d server: %v", i, srvErr)
		}
		if cliErr != nil {
			t.Fatalf("iteration %d client Subscribe: %v", i, cliErr)
		}
	}
}

// ---------------------------------------------------------------------------
// Accept-side handles: Request.AcceptSubscribe / Request.AcceptPublish
// ---------------------------------------------------------------------------

// TestRequestAcceptSubscribe exercises the accept side end to end: the server
// answers an inbound SUBSCRIBE with AcceptSubscribe, gets a Publication, and
// pushes an object on it; the subscriber reads it back and the auto-assigned
// Track Alias is consistent across SUBSCRIBE_OK, the Publication, and the
// inbound subgroup header.
func TestRequestAcceptSubscribe(t *testing.T) {
	cli, srv := openPair(t)
	ctx := t.Context()

	var (
		wg          sync.WaitGroup
		serverErr   error
		serverAlias uint64
	)
	wg.Go(func() {
		req, err := srv.AcceptRequest(ctx)
		if err != nil {
			serverErr = err
			return
		}
		pub, err := req.AcceptSubscribe(nil)
		if err != nil {
			serverErr = err
			return
		}
		serverAlias = pub.TrackAlias()
		sg, err := pub.OpenSubgroup(message.SubgroupHeader{
			SubgroupIDMode: message.SubgroupIDImplicitZero,
			GroupID:        3,
		})
		if err != nil {
			serverErr = err
			return
		}
		if err := sg.WriteObjectAt(0, &message.SubgroupObject{Payload: []byte("hi")}); err != nil {
			serverErr = err
			return
		}
		serverErr = sg.Close()
	})

	var (
		clientErr   error
		gotSubAlias uint64
		gotHdrAlias uint64
		gotPayload  string
		gotGroup    uint64
	)
	wg.Go(func() {
		sub, err := cli.Subscribe(ctx, &message.Subscribe{
			Namespace: wire.Namespace("ns"),
			Name:      []byte("track"),
		})
		if err != nil {
			clientErr = err
			return
		}
		gotSubAlias = sub.TrackAlias()
		ds, err := cli.AcceptDataStream(ctx)
		if err != nil {
			clientErr = err
			return
		}
		in, ok := ds.(*session.IncomingSubgroupStream)
		if !ok {
			clientErr = fmt.Errorf("got %T, want *IncomingSubgroupStream", ds)
			return
		}
		gotHdrAlias = in.Header.TrackAlias
		obj, err := in.ReadDecoded()
		if err != nil {
			clientErr = err
			return
		}
		gotPayload = string(obj.Payload)
		gotGroup = obj.GroupID
		_ = sub.Close()
	})
	wg.Wait()

	if serverErr != nil {
		t.Fatalf("server: %v", serverErr)
	}
	if clientErr != nil {
		t.Fatalf("client: %v", clientErr)
	}
	if gotSubAlias != serverAlias || gotHdrAlias != serverAlias {
		t.Errorf("alias mismatch: subscribe=%d header=%d server=%d", gotSubAlias, gotHdrAlias, serverAlias)
	}
	if gotPayload != "hi" {
		t.Errorf("payload = %q, want %q", gotPayload, "hi")
	}
	if gotGroup != 3 {
		t.Errorf("GroupID = %d, want 3", gotGroup)
	}
}

// TestAcceptWrongType verifies the accept helpers reject a mismatched request
// type without writing a response.
func TestAcceptWrongType(t *testing.T) {
	t.Run("AcceptPublish on SUBSCRIBE", func(t *testing.T) {
		client, server := openPair(t)
		sub := &message.Subscribe{
			RequestID: client.AllocRequestID(),
			Namespace: wire.Namespace("ns"),
			Name:      []byte("t"),
		}
		_, gotResp := runRequestRoundTrip(t, client, server, sub, func(r *session.Request) error {
			if _, err := r.AcceptPublish(); err == nil {
				t.Error("AcceptPublish on a SUBSCRIBE request: want error, got nil")
			}
			return r.RejectError(moqt.RequestDoesNotExist, "wrong type")
		})
		if _, ok := gotResp.(*message.RequestError); !ok {
			t.Errorf("client got %T, want *message.RequestError", gotResp)
		}
	})

	t.Run("AcceptSubscribe on PUBLISH", func(t *testing.T) {
		client, server := openPair(t)
		pub := &message.Publish{
			RequestID:  client.AllocRequestID(),
			Namespace:  wire.Namespace("ns"),
			Name:       []byte("t"),
			TrackAlias: 1,
		}
		_, gotResp := runRequestRoundTrip(t, client, server, pub, func(r *session.Request) error {
			if _, err := r.AcceptSubscribe(nil); err == nil {
				t.Error("AcceptSubscribe on a PUBLISH request: want error, got nil")
			}
			return r.RejectError(moqt.RequestDoesNotExist, "wrong type")
		})
		if _, ok := gotResp.(*message.RequestError); !ok {
			t.Errorf("client got %T, want *message.RequestError", gotResp)
		}
	})
}

// TestIncomingSubgroupStreamTrackKey verifies AcceptDataStream resolves a
// subgroup's Track Alias to the subscribed track via the inbound alias
// registry, and reports ok=false for an alias that was never registered.
func TestIncomingSubgroupStreamTrackKey(t *testing.T) {
	t.Run("resolved", func(t *testing.T) {
		cli, srv := openPair(t)
		ctx := t.Context()

		var (
			wg        sync.WaitGroup
			serverErr error
		)
		wg.Go(func() {
			req, err := srv.AcceptRequest(ctx)
			if err != nil {
				serverErr = err
				return
			}
			pub, err := req.AcceptSubscribe(nil)
			if err != nil {
				serverErr = err
				return
			}
			sg, err := pub.OpenSubgroup(message.SubgroupHeader{
				SubgroupIDMode: message.SubgroupIDImplicitZero,
				GroupID:        0,
			})
			if err != nil {
				serverErr = err
				return
			}
			serverErr = sg.Close()
		})

		var (
			clientErr error
			gotKey    track.Key
			gotOK     bool
		)
		wg.Go(func() {
			sub, err := cli.Subscribe(ctx, &message.Subscribe{
				Namespace: wire.Namespace("room", "a"),
				Name:      []byte("video"),
			})
			if err != nil {
				clientErr = err
				return
			}
			defer sub.Close()
			ds, err := cli.AcceptDataStream(ctx)
			if err != nil {
				clientErr = err
				return
			}
			in, ok := ds.(*session.IncomingSubgroupStream)
			if !ok {
				clientErr = fmt.Errorf("got %T, want *IncomingSubgroupStream", ds)
				return
			}
			gotKey, gotOK = in.TrackKey()
		})
		wg.Wait()

		if serverErr != nil {
			t.Fatalf("server: %v", serverErr)
		}
		if clientErr != nil {
			t.Fatalf("client: %v", clientErr)
		}
		if !gotOK {
			t.Fatal("TrackKey not resolved, want ok=true")
		}
		if want := track.NewKey(wire.Namespace("room", "a"), []byte("video")); gotKey != want {
			t.Errorf("TrackKey = %v, want %v", gotKey, want)
		}
	})

	t.Run("unregistered alias", func(t *testing.T) {
		cli, srv := openPair(t)
		ctx := t.Context()

		var wg sync.WaitGroup
		wg.Go(func() {
			// Push a subgroup on an alias the client never subscribed to.
			sg, err := srv.OpenSubgroup(message.SubgroupHeader{
				SubgroupIDMode: message.SubgroupIDImplicitZero,
				TrackAlias:     99,
				GroupID:        0,
			})
			if err != nil {
				return
			}
			_ = sg.Close()
		})

		ds, err := cli.AcceptDataStream(ctx)
		if err != nil {
			t.Fatalf("AcceptDataStream: %v", err)
		}
		in, ok := ds.(*session.IncomingSubgroupStream)
		if !ok {
			t.Fatalf("got %T, want *IncomingSubgroupStream", ds)
		}
		if _, resolved := in.TrackKey(); resolved {
			t.Error("TrackKey resolved an unregistered alias, want ok=false")
		}
		wg.Wait()
	})
}

// TestSharedTrackAliasTakesLatestProperties: a second subscription sharing an
// alias (§3.1) replaces the cached Track Properties (§8.4), so its
// DEFAULT_PUBLISHER_PRIORITY is what inheriting subgroups get.
func TestSharedTrackAliasTakesLatestProperties(t *testing.T) {
	cli, _ := openPair(t)
	key := track.NewKey(wire.TrackNamespace{[]byte("ns")}, []byte("t"))
	props := func(prio uint64) []byte {
		return message.AppendTrackProperties([]wire.KVPair{
			{Type: message.PropertyDefaultPublisherPriority, IntVal: prio},
		})
	}
	if err := cli.RegisterInboundTrack(42, key, props(10)); err != nil {
		t.Fatalf("first register: %v", err)
	}
	if err := cli.RegisterInboundTrack(42, key, props(200)); err != nil {
		t.Fatalf("second register: %v", err)
	}
	if in, ok := cli.LookupInboundTrack(42); !ok || in.DefaultPublisherPriority != 200 {
		t.Fatalf("LookupInboundTrack(42) = (%+v, %v), want the latest priority 200", in, ok)
	}
}
