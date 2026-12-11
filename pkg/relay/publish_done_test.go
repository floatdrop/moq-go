package relay_test

import (
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/relay"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"
)

// PUBLISH_DONE (§9.9) as the relay sends it downstream: its status code,
// its Stream Count, and its timing after every stream closes.

// TestPublishDone_UpstreamCodeByMeaning: an upstream PUBLISH_DONE code about
// the track is passed downstream as is; one about the relay's own upstream
// subscription becomes INTERNAL_ERROR (§12.4).
func TestPublishDone_UpstreamCodeByMeaning(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		upstream, want moqt.PublishDoneCode
	}{
		{moqt.PublishDoneTrackEnded, moqt.PublishDoneTrackEnded},
		{moqt.PublishDoneMalformedTrack, moqt.PublishDoneMalformedTrack},
		{moqt.PublishDoneInternalError, moqt.PublishDoneInternalError},
		{moqt.PublishDoneTooFarBehind, moqt.PublishDoneInternalError},
		{moqt.PublishDoneUpdateFailed, moqt.PublishDoneInternalError},
		{moqt.PublishDoneUnauthorized, moqt.PublishDoneInternalError},
	} {
		t.Run(fmt.Sprintf("%#x", uint64(tc.upstream)), func(t *testing.T) {
			t.Parallel()
			pubSess, teardown := connectRelay(t, relay.Config{})
			defer teardown()
			pub := publishVideoTrack(t, pubSess, "cam1", 1)
			subReq := subscribeCam1(t, dialAnotherClient(t, pubSess))
			if err := pub.Done(tc.upstream, "upstream says"); err != nil {
				t.Fatalf("Done: %v", err)
			}
			if pd := awaitPublishDone(t, subReq); pd.StatusCode != tc.want {
				t.Fatalf("downstream PUBLISH_DONE %#x, want %#x for an upstream %#x",
					pd.StatusCode, tc.want, tc.upstream)
			}
		})
	}
}

// The StreamCount tests pin the exact count of data streams the relay opened
// for the subscription, fill fetch streams included (§9.9).

// TestPublishDone_StreamCount_NoStreams: no streams opened, count 0.
func TestPublishDone_StreamCount_NoStreams(t *testing.T) {
	t.Parallel()
	pubSess, _ := newCam1Publisher(t, nil)
	subReq := subscribeCam1(t, dialAnotherClient(t, pubSess))

	_ = pubSess.Close(0, "publisher leaving")
	if pd := awaitPublishDone(t, subReq); pd.StreamCount != 0 {
		t.Errorf("StreamCount = %d, want 0 (no streams opened)", pd.StreamCount)
	}
}

// TestPublishDone_StreamCount_SubgroupStreams: one subgroup stream per group.
func TestPublishDone_StreamCount_SubgroupStreams(t *testing.T) {
	t.Parallel()
	pubSess, alias := newCam1Publisher(t, nil)
	subSess := dialAnotherClient(t, pubSess)
	subReq := subscribeCam1(t, subSess)

	for _, group := range []uint64{3, 4} {
		publishObjects(t, pubSess, alias, group, 1)
		if !awaitSubgroupObject(t, subSess, 2*time.Second) {
			t.Fatalf("group %d was not forwarded", group)
		}
	}

	_ = pubSess.Close(0, "publisher leaving")
	if pd := awaitPublishDone(t, subReq); pd.StreamCount != 2 {
		t.Errorf("StreamCount = %d, want 2 (one subgroup stream per group)", pd.StreamCount)
	}
}

// TestPublishDone_StreamCount_FillStream: the fill fetch stream counts.
func TestPublishDone_StreamCount_FillStream(t *testing.T) {
	t.Parallel()
	pubSess, alias := newCam1Publisher(t, nil)
	// A live subscriber first, so the relay caches group 3 for the fill.
	liveSess := dialAnotherClient(t, pubSess)
	liveReq := subscribeCam1(t, liveSess)
	// Read the live subscription's own PUBLISH_DONE: the relay notifies
	// subscribers one at a time, and an unread one blocks the unbuffered
	// test pipe before it reaches the fill subscriber.
	go func() { _, _ = message.Parse(liveReq) }()
	publishObjects(t, pubSess, alias, 3, 1)
	if !awaitSubgroupObject(t, liveSess, 2*time.Second) {
		t.Fatal("group 3 was not forwarded")
	}

	subSess := dialAnotherClient(t, pubSess)
	subReq := subscribeCam1(t, subSess,
		message.NextObjectFilter(),
		message.FillParametersParam(message.Parameters{message.UnfilteredFilter()}),
	)
	ds, err := subSess.AcceptDataStream(t.Context())
	if err != nil {
		t.Fatalf("AcceptDataStream: %v", err)
	}
	fs, ok := ds.(*session.IncomingFetchStream)
	if !ok {
		t.Fatalf("got %T, want the fill *IncomingFetchStream", ds)
	}
	_ = decodeFetchStream(t, fs, message.GroupOrderAscending) // to FIN

	_ = pubSess.Close(0, "publisher leaving")
	if pd := awaitPublishDone(t, subReq); pd.StreamCount != 1 {
		t.Errorf("StreamCount = %d, want 1 (the fill fetch stream)", pd.StreamCount)
	}
}

// TestPublishDone_AfterStreamsClose: PUBLISH_DONE waits for the relay's open
// subgroup stream to the subscriber to close (§9.9).
func TestPublishDone_AfterStreamsClose(t *testing.T) {
	t.Parallel()
	const stillOpen = 300 * time.Millisecond

	pubSess, teardown := connectRelay(t, relay.Config{})
	defer teardown()
	pub := publishVideoTrack(t, pubSess, "cam1", 1)
	subSess := dialAnotherClient(t, pubSess)
	subReq := subscribeCam1(t, subSess)

	sg, err := pub.OpenSubgroup(message.SubgroupHeader{SubgroupIDMode: message.SubgroupIDExplicit})
	if err != nil {
		t.Fatalf("OpenSubgroup: %v", err)
	}
	wrote := make(chan struct{})
	go func() {
		defer close(wrote)
		_ = sg.WriteObject(&message.SubgroupObject{Payload: []byte("x")})
	}()

	ds, err := subSess.AcceptDataStream(t.Context())
	if err != nil {
		t.Fatalf("AcceptDataStream: %v", err)
	}
	in, ok := ds.(*session.IncomingSubgroupStream)
	if !ok {
		t.Fatalf("AcceptDataStream = %T, want a subgroup stream", ds)
	}
	if _, err := in.ReadObject(); err != nil {
		t.Fatalf("ReadObject: %v", err)
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for {
			if _, err := in.ReadObject(); err != nil {
				if !errors.Is(err, io.EOF) {
					t.Logf("subgroup stream ended with %v", err)
				}
				return
			}
		}
	}()

	// End the track, and close the subgroup stream only a while later.
	if err := pub.Done(moqt.PublishDoneTrackEnded, "done"); err != nil {
		t.Fatalf("Done: %v", err)
	}
	time.AfterFunc(stillOpen, func() {
		<-wrote
		_ = sg.Close()
	})

	awaitPublishDone(t, subReq)
	select {
	case <-ended:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("PUBLISH_DONE arrived while the relay's subgroup stream to the subscriber was still open")
	}
}

// TestPublishDone_EndedSubscriptionStopsAtNextObject: a subscription ended with
// UPDATE_FAILED (§9.5.1) while its upstream stays live has its open stream reset
// at the next Object, so PUBLISH_DONE is not held while the upstream runs.
func TestPublishDone_EndedSubscriptionStopsAtNextObject(t *testing.T) {
	t.Parallel()
	pubSess, teardown := connectRelay(t, relay.Config{})
	defer teardown()
	pub := publishVideoTrack(t, pubSess, "cam1", 1)
	subSess := dialAnotherClient(t, pubSess)
	subReq := subscribeCam1(t, subSess)

	sg, err := pub.OpenSubgroup(message.SubgroupHeader{SubgroupIDMode: message.SubgroupIDExplicit})
	if err != nil {
		t.Fatalf("OpenSubgroup: %v", err)
	}
	// Object 0, then, once the update is refused, an Object every 50ms as a
	// live upstream would. The first one after the refusal may still beat
	// the relay's termination; a later one cannot.
	rejected := make(chan struct{})
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		if sg.WriteObject(&message.SubgroupObject{Payload: []byte("0")}) != nil {
			return
		}
		<-rejected
		for {
			if sg.WriteObject(&message.SubgroupObject{ObjectIDDelta: 0, Payload: []byte("n")}) != nil {
				return
			}
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}()
	ds, err := subSess.AcceptDataStream(t.Context())
	if err != nil {
		t.Fatalf("AcceptDataStream: %v", err)
	}
	in, ok := ds.(*session.IncomingSubgroupStream)
	if !ok {
		t.Fatalf("AcceptDataStream = %T, want a subgroup stream", ds)
	}
	if _, err := in.ReadObject(); err != nil {
		t.Fatalf("ReadObject: %v", err)
	}
	go func() {
		for {
			if _, err := in.ReadObject(); err != nil {
				return
			}
		}
	}()

	// A request-scoped malformed update: REQUEST_ERROR, then UPDATE_FAILED.
	_, err = subSess.UpdateRequest(t.Context(), subReq, message.Parameters{badRangeFilter()})
	requireRejectedWithCode(t, err, moqt.RequestInvalidFilter)
	close(rejected) // the upstream subgroup goes on, and its stream stays open

	if pd := awaitPublishDone(t, subReq); pd.StatusCode != moqt.PublishDoneUpdateFailed {
		t.Fatalf("PUBLISH_DONE status %#x, want UPDATE_FAILED", uint64(pd.StatusCode))
	}
}

// The close paths below each report their stream to the subscription; one
// that did not would hold PUBLISH_DONE for good, and one that reported twice
// would let it out while a stream is still open.

// TestPublishDone_AfterGapReopen: a §11.3.2 gap resets the subgroup stream
// and reopens it. PUBLISH_DONE must still come, and not before the reopened
// stream ends.
func TestPublishDone_AfterGapReopen(t *testing.T) {
	t.Parallel()
	const stillOpen = 300 * time.Millisecond
	pubSess, teardown := connectRelay(t, relay.Config{})
	defer teardown()
	pub := publishVideoTrack(t, pubSess, "cam1", 1)
	other := publishVideoTrack(t, dialAnotherClient(t, pubSess), "cam1", 2)
	subSess := dialAnotherClient(t, pubSess)
	subReq := subscribeCam1(t, subSess)

	hdr := message.SubgroupHeader{SubgroupIDMode: message.SubgroupIDExplicit}
	sg, err := pub.OpenSubgroup(hdr)
	if err != nil {
		t.Fatalf("OpenSubgroup: %v", err)
	}
	otherSg, err := other.OpenSubgroup(hdr)
	if err != nil {
		t.Fatalf("other OpenSubgroup: %v", err)
	}
	wrote := make(chan struct{})
	go func() {
		defer close(wrote)
		_ = sg.WriteObject(&message.SubgroupObject{Payload: []byte("0")})
		// Objects 0 and 2 from two upstreams: in either order, neither is the
		// next Object after the other (§11.3.2), so the relay resets the
		// first stream and opens another.
		_ = otherSg.WriteObjectAt(2, &message.SubgroupObject{Payload: []byte("2")})
		_ = otherSg.Close()
	}()
	ended := make(chan struct{}, 2)
	for range 2 {
		ds, err := subSess.AcceptDataStream(t.Context())
		if err != nil {
			t.Fatalf("AcceptDataStream: %v", err)
		}
		in, ok := ds.(*session.IncomingSubgroupStream)
		if !ok {
			t.Fatalf("AcceptDataStream = %T, want a subgroup stream", ds)
		}
		go func() {
			for {
				if _, err := in.ReadObject(); err != nil {
					ended <- struct{}{}
					return
				}
			}
		}()
	}

	// PUBLISH_DONE goes out once both upstreams are done.
	if err := other.Done(moqt.PublishDoneTrackEnded, "done"); err != nil {
		t.Fatalf("other Done: %v", err)
	}
	if err := pub.Done(moqt.PublishDoneTrackEnded, "done"); err != nil {
		t.Fatalf("Done: %v", err)
	}
	time.AfterFunc(stillOpen, func() {
		<-wrote
		_ = sg.Close()
	})
	awaitPublishDone(t, subReq)
	for range 2 {
		select {
		case <-ended:
		case <-time.After(100 * time.Millisecond):
			t.Fatal("PUBLISH_DONE arrived while a subgroup stream to the subscriber was still open")
		}
	}
}

// TestPublishDone_AfterDeliveryTimeout: a subgroup stream reset for §5.2
// OBJECT_DELIVERY_TIMEOUT still counts as closed.
func TestPublishDone_AfterDeliveryTimeout(t *testing.T) {
	t.Parallel()
	const timeout = 50 * time.Millisecond
	pubSess, teardown := connectRelay(t, relay.Config{})
	defer teardown()
	pub := publishVideoTrack(t, pubSess, "cam1", 1)
	subSess := dialAnotherClient(t, pubSess)
	subReq := subscribeCam1(t, subSess, message.ObjectDeliveryTimeoutParam(timeout))

	sg, err := pub.OpenSubgroup(message.SubgroupHeader{SubgroupIDMode: message.SubgroupIDExplicit})
	if err != nil {
		t.Fatalf("OpenSubgroup: %v", err)
	}
	go func() {
		for range 3 {
			_ = sg.WriteObject(&message.SubgroupObject{Payload: []byte("x")})
		}
		_ = sg.Close()
	}()
	ds, err := subSess.AcceptDataStream(t.Context())
	if err != nil {
		t.Fatalf("AcceptDataStream: %v", err)
	}
	// Not reading stalls the relay's writer, so the Objects queued behind it
	// age past the timeout and the stream is reset.
	time.Sleep(4 * timeout)
	copied := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, ds)
		copied <- err
	}()

	if err := pub.Done(moqt.PublishDoneTrackEnded, "done"); err != nil {
		t.Fatalf("Done: %v", err)
	}
	awaitPublishDone(t, subReq)
	// The path under test is the reset: a FIN would mean the timeout never
	// fired and this test proved nothing.
	select {
	case err := <-copied:
		if err == nil {
			t.Fatal("the subgroup stream ended with a FIN; want the DELIVERY_TIMEOUT reset")
		}
	case <-time.After(time.Second):
		t.Fatal("the subgroup stream never ended")
	}
}

// TestPublishDone_AfterFailedFill: a fill fetch stream the relay opens only to
// reset it (§3.4.1) still counts as closed.
func TestPublishDone_AfterFailedFill(t *testing.T) {
	t.Parallel()
	pubSess, teardown := connectRelay(t, relay.Config{})
	defer teardown()
	pub := publishVideoTrack(t, pubSess, "cam1", 1)
	// Content first, so a fill has something to cover.
	cacher := dialAnotherClient(t, pubSess)
	subscribeCam1(t, cacher)
	publishSubgroupWith(t, pub, 0, 1, nil)
	if !awaitSubgroupObject(t, cacher, 2*time.Second) {
		t.Fatal("the object never reached the relay")
	}

	// An invalid Range Filter in FILL_PARAMETERS fails the fill after
	// SUBSCRIBE_OK.
	subSess := dialAnotherClient(t, pubSess)
	subReq := subscribeCam1(t, subSess, message.FillParametersParam(message.Parameters{badRangeFilter()}))
	ds, err := subSess.AcceptDataStream(t.Context())
	if err != nil {
		t.Fatalf("AcceptDataStream (fill): %v", err)
	}
	go func() { _, _ = io.Copy(io.Discard, ds) }()

	if err := pub.Done(moqt.PublishDoneTrackEnded, "done"); err != nil {
		t.Fatalf("Done: %v", err)
	}
	if pd := awaitPublishDone(t, subReq); pd.StreamCount != 1 {
		t.Errorf("StreamCount = %d, want 1 (the reset fill stream)", pd.StreamCount)
	}
}

// The StreamBeforeUpstream tests route a stream while its upstream is being
// registered, after its alias (§3.1.3): the stream counts towards the
// upstream's Stream Count, so the PUBLISH_DONE after it is not held back.
// They share the alias hook, so they do not run in parallel.

// TestPublishDone_StreamBeforeUpstream_Subscribe: on the relay's upstream
// SUBSCRIBE, a stream routed before the SUBSCRIBE_OK's upstream registers.
func TestPublishDone_StreamBeforeUpstream_Subscribe(t *testing.T) {
	const name = "cam-subscribe-before-upstream"
	store := discovery.NewMemoryStore()
	defer store.Close()
	relayA, relayB := startRelayPair(t.Context(), store)
	defer relayB.stop(t)
	defer relayA.stop(t)
	pubSess, pub := publishOnRelay(t, relayB, name, 7)
	defer func() { _ = pubSess.Close(0, "done") }()

	routeEarly := func() {
		sg, err := pub.OpenSubgroup(message.SubgroupHeader{GroupID: 0, SubgroupIDMode: message.SubgroupIDExplicit})
		if err == nil {
			_ = sg.WriteObject(&message.SubgroupObject{Payload: []byte("x")})
			_ = sg.Close()
		}
		// Relay A routes the stream while its upstream is unregistered.
		time.Sleep(50 * time.Millisecond)
	}
	var once sync.Once
	t.Cleanup(relay.SetTestHookAfterAliasRegistered(func(n track.FullTrackName) {
		if string(n.Name) == name {
			once.Do(routeEarly)
		}
	}))

	subSess := dialClient(t, relayA)
	defer func() { _ = subSess.Close(0, "done") }()
	subReq := subscribeTo(t, subSess, name)
	if err := pub.Done(moqt.PublishDoneTrackEnded, "over"); err != nil {
		t.Fatalf("Done: %v", err)
	}
	awaitPromptPublishDone(t, subReq)
}

// TestPublishDone_StreamBeforeUpstream_Publish: on a PUBLISH, a stream the
// publisher sends before PUBLISH_OK (§9.8), routed before the upstream
// registers.
func TestPublishDone_StreamBeforeUpstream_Publish(t *testing.T) {
	const name, alias = "cam-publish-before-upstream", uint64(78)
	windowOpen, written := make(chan struct{}), make(chan struct{})
	// The hook must not strand the relay's PUBLISH handler on a Fatalf.
	releaseWriter := sync.OnceFunc(func() { close(written) })
	defer releaseWriter()
	t.Cleanup(relay.SetTestHookAfterAliasRegistered(func(n track.FullTrackName) {
		if string(n.Name) != name {
			return
		}
		close(windowOpen)
		<-written
		// The relay routes the stream while its upstream is unregistered.
		time.Sleep(50 * time.Millisecond)
	}))

	pubSess, teardown := connectRelay(t, relay.Config{})
	defer teardown()
	published := make(chan *session.Publication, 1)
	go func() {
		pub, err := pubSess.Publish(t.Context(), &message.Publish{
			Namespace: ns("video"), Name: []byte(name), TrackAlias: alias,
		})
		if err != nil {
			t.Errorf("Publish: %v", err)
		}
		published <- pub
	}()
	<-windowOpen
	if err := writeSubgroup(pubSess, subgroupHeader(alias, 0), 1); err != nil {
		t.Fatalf("subgroup: %v", err)
	}
	releaseWriter()
	pub := <-published
	if pub == nil {
		t.FailNow()
	}

	subReq := subscribeTo(t, dialAnotherClient(t, pubSess), name)
	// The stream was opened on the session, so the Publication does not count
	// it: the PUBLISH_DONE is written here.
	if err := message.Marshal(pub.Stream, &message.PublishDone{
		StatusCode: moqt.PublishDoneTrackEnded, StreamCount: 1, ErrorReason: "over",
	}); err != nil {
		t.Fatalf("PUBLISH_DONE: %v", err)
	}
	_ = pub.Stream.Close()
	awaitPromptPublishDone(t, subReq)
}

// subscribeTo SUBSCRIBEs sess to video/name, draining its data streams; the
// subscription closes at cleanup.
func subscribeTo(t *testing.T, sess *session.Session, name string) *session.Subscription {
	t.Helper()
	sub, err := sess.Subscribe(t.Context(), &message.Subscribe{Namespace: ns("video"), Name: []byte(name)})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	t.Cleanup(func() { _ = sub.Close() })
	go func() {
		for {
			ds, err := sess.AcceptDataStream(t.Context())
			if err != nil {
				return
			}
			if in, ok := ds.(*session.IncomingSubgroupStream); ok {
				go func() { _, _ = io.Copy(io.Discard, in) }()
			}
		}
	}()
	return sub
}

// awaitPromptPublishDone checks that sub's PUBLISH_DONE, TRACK_ENDED, comes
// well before lateStreamWait.
func awaitPromptPublishDone(t *testing.T, sub *session.Subscription) {
	t.Helper()
	start := time.Now()
	pd := awaitPublishDone(t, sub)
	if waited := time.Since(start); waited > time.Second {
		t.Errorf("downstream PUBLISH_DONE after %v, want it promptly", waited)
	}
	if pd.StatusCode != moqt.PublishDoneTrackEnded {
		t.Errorf("downstream PUBLISH_DONE %#x %q, want TRACK_ENDED", uint64(pd.StatusCode), pd.ErrorReason)
	}
}

// TestPublishDone_LateOpeningStreams: an upstream's PUBLISH_DONE "is likely
// to arrive at the receiver before late-arriving objects, and often even
// late-opening streams" (§9.9), so the relay forwards the streams its Stream
// Count says are coming before it sends its own, on either path an upstream
// takes. The tests here write PUBLISH_DONE before the streams it counts,
// standing in for that reordering.
func TestPublishDone_LateOpeningStreams(t *testing.T) {
	t.Parallel()
	const streams = 2
	for _, path := range []string{"PUBLISH", "SUBSCRIBE"} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			upSess, teardown := connectRelay(t, relay.Config{})
			defer teardown()
			subSess := dialAnotherClient(t, upSess)
			var (
				alias  uint64
				pub    *session.Publication
				subReq *session.Subscription
				subs   <-chan acceptedSubscribe
			)
			switch path {
			case "PUBLISH":
				alias = 7
				pub = publishVideoTrack(t, upSess, "cam1", alias)
				subReq = subscribeCam1(t, subSess)
			case "SUBSCRIBE":
				subs = acceptSubscribes(t, upSess)
				publishNS(t, upSess, "video")
				subReq = subscribeCam1(t, subSess)
				select {
				case a := <-subs:
					alias, pub = a.alias, a.pub
				case <-time.After(2 * time.Second):
					t.Fatal("the relay did not SUBSCRIBE upstream")
				}
			}
			var objects atomic.Int64
			go func() {
				for {
					ds, err := subSess.AcceptDataStream(t.Context())
					if err != nil {
						return
					}
					if in, ok := ds.(*session.IncomingSubgroupStream); ok {
						go func() {
							for _, err := in.ReadObject(); err == nil; _, err = in.ReadObject() {
								objects.Add(1)
							}
						}()
					}
				}
			}()

			// The Publication counts only its own subgroups, so PUBLISH_DONE
			// is written here, ahead of the streams it counts.
			if err := message.Marshal(pub.Stream, &message.PublishDone{
				StatusCode: moqt.PublishDoneTrackEnded, StreamCount: streams, ErrorReason: "over",
			}); err != nil {
				t.Fatalf("PUBLISH_DONE: %v", err)
			}
			_ = pub.Stream.Close()
			time.Sleep(50 * time.Millisecond)
			// The upstream is gone meanwhile: a new SUBSCRIBE is not served
			// from it, but as if it never was.
			lateSess := dialAnotherClient(t, upSess)
			go drainAll(t.Context(), lateSess)
			late, err := lateSess.Subscribe(t.Context(), &message.Subscribe{
				Namespace: ns("video"), Name: []byte("cam1"),
			})
			switch path {
			case "PUBLISH":
				if err == nil {
					_ = late.Close()
					t.Error("a SUBSCRIBE was served from a publication that sent PUBLISH_DONE")
				}
			case "SUBSCRIBE":
				if err != nil {
					t.Errorf("SUBSCRIBE: %v", err)
				}
				select {
				case a := <-subs:
					// It ends at once: the subscribers' PUBLISH_DONE still
					// waits for the streams the first upstream's counts.
					if err := message.Marshal(a.pub.Stream, &message.PublishDone{
						StatusCode: moqt.PublishDoneTrackEnded, ErrorReason: "over",
					}); err != nil {
						t.Fatalf("PUBLISH_DONE: %v", err)
					}
					_ = a.pub.Stream.Close()
					time.Sleep(50 * time.Millisecond)
				case <-time.After(2 * time.Second):
					t.Error("the relay did not SUBSCRIBE upstream again")
				}
			}
			for g := range uint64(streams) {
				// A relay that dropped the alias resets the stream.
				_ = writeSubgroup(upSess, subgroupHeader(alias, g), 1)
			}

			pd := awaitPublishDone(t, subReq)
			if pd.StatusCode != moqt.PublishDoneTrackEnded || pd.StreamCount != streams {
				t.Errorf("downstream PUBLISH_DONE %#x %q, Stream Count %d, want TRACK_ENDED and %d",
					uint64(pd.StatusCode), pd.ErrorReason, pd.StreamCount, streams)
			}
			waitFor(t, time.Second, func() bool { return objects.Load() == streams },
				"the subscriber did not get every object")
		})
	}
}

// TestPublishDone_AliasReusedDuringHold: once its subscription is
// Terminated, a publisher may bind its Track Alias to another track, as only
// an Established subscription's alias is DUPLICATE_TRACK_ALIAS (§3.1.3),
// even while the relay waits for the streams the PUBLISH_DONE counts.
func TestPublishDone_AliasReusedDuringHold(t *testing.T) {
	t.Parallel()
	const alias = 9
	for _, path := range []string{"PUBLISH", "SUBSCRIBE"} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			upSess, teardown := connectRelay(t, relay.Config{})
			defer teardown()
			subSess := dialAnotherClient(t, upSess)
			go drainAll(t.Context(), subSess)
			// On the SUBSCRIBE path, the publisher answers each with alias.
			accepted := make(chan *session.Publication, 2)
			next := func() *session.Publication {
				t.Helper()
				select {
				case p := <-accepted:
					return p
				case <-time.After(2 * time.Second):
					t.Fatal("the relay did not SUBSCRIBE upstream")
					return nil
				}
			}
			var pub *session.Publication
			switch path {
			case "PUBLISH":
				pub = publishVideoTrack(t, upSess, "cam1", alias)
				subscribeCam1(t, subSess)
			case "SUBSCRIBE":
				go func() {
					for {
						r, err := upSess.AcceptRequest(t.Context())
						if err != nil {
							return
						}
						if _, ok := r.First.(*message.Subscribe); !ok {
							continue
						}
						p, err := r.AcceptSubscribe(&message.SubscribeOK{TrackAlias: alias})
						if err != nil {
							return
						}
						accepted <- p
					}
				}()
				publishNS(t, upSess, "video")
				subscribeCam1(t, subSess)
				pub = next()
			}

			// The stream it counts never comes, so the relay waits.
			if err := message.Marshal(pub.Stream, &message.PublishDone{
				StatusCode: moqt.PublishDoneTrackEnded, StreamCount: 1, ErrorReason: "over",
			}); err != nil {
				t.Fatalf("PUBLISH_DONE: %v", err)
			}
			_ = pub.Stream.Close()
			time.Sleep(50 * time.Millisecond)
			switch path {
			case "PUBLISH":
				publishVideoTrack(t, upSess, "cam2", alias)
			case "SUBSCRIBE":
				subscribeTo(t, subSess, "cam2")
				next()
			}
			select {
			case <-upSess.Done():
				t.Fatal("the publisher's session closed: the alias was still bound to cam1")
			case <-time.After(200 * time.Millisecond):
			}
		})
	}
}

// TestPublishDone_SharedAlias: a publisher may give subscriptions of one
// Track one alias (§3.1), and an Object under it "could be for either
// Subscription" (§3.1.3). No Stream Count is then the subscription's alone,
// so the relay waits on none: the subscriber's PUBLISH_DONE follows the last
// upstream's at once, whichever paths the upstreams took.
func TestPublishDone_SharedAlias(t *testing.T) {
	t.Parallel()
	const alias = 9
	for _, first := range []string{"PUBLISH", "SUBSCRIBE"} {
		t.Run(first+" then PUBLISH", func(t *testing.T) {
			t.Parallel()
			upSess, teardown := connectRelay(t, relay.Config{})
			defer teardown()
			subSess := dialAnotherClient(t, upSess)
			go drainAll(t.Context(), subSess)
			var (
				pubs []*session.Publication
				sub  *session.Subscription
			)
			switch first {
			case "PUBLISH":
				pubs = append(pubs, publishVideoTrack(t, upSess, "cam1", alias))
			case "SUBSCRIBE":
				accepted := make(chan *session.Publication, 1)
				go func() {
					for {
						r, err := upSess.AcceptRequest(t.Context())
						if err != nil {
							return
						}
						if _, ok := r.First.(*message.Subscribe); !ok {
							continue
						}
						if p, err := r.AcceptSubscribe(&message.SubscribeOK{TrackAlias: alias}); err == nil {
							accepted <- p
						}
					}
				}()
				publishNS(t, upSess, "video")
				sub = subscribeCam1(t, subSess)
				select {
				case p := <-accepted:
					pubs = append(pubs, p)
				case <-time.After(2 * time.Second):
					t.Fatal("the relay did not SUBSCRIBE upstream")
				}
			}
			pubs = append(pubs, publishVideoTrack(t, upSess, "cam1", alias))
			if sub == nil {
				sub = subscribeCam1(t, subSess)
			}
			for _, pub := range pubs {
				// The streams it counts never come.
				if err := message.Marshal(pub.Stream, &message.PublishDone{
					StatusCode: moqt.PublishDoneTrackEnded, StreamCount: 3, ErrorReason: "over",
				}); err != nil {
					t.Fatalf("PUBLISH_DONE: %v", err)
				}
				_ = pub.Stream.Close()
			}
			awaitPromptPublishDone(t, sub)
		})
	}
}

// TestPublishDone_RepublishedDuringHold: a track that comes again while the
// relay holds back its last upstream's end for the streams still coming
// (§9.9) is offered again to a SUBSCRIBE_TRACKS holder (§3.6), once the hold
// has ended the publication forwarded to it before, whichever path the
// upstreams took.
func TestPublishDone_RepublishedDuringHold(t *testing.T) {
	t.Parallel()
	for _, path := range []string{"PUBLISH", "SUBSCRIBE"} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			upSess, teardown := connectRelay(t, relay.Config{})
			defer teardown()
			holder := dialAnotherClient(t, upSess)
			go drainAll(t.Context(), holder)
			reqs := forwardedPublishes(t, holder)
			subscribeTracks(t, holder, ns("video"))
			// On the SUBSCRIBE path, the publisher answers each with the next
			// alias.
			accepted := make(chan *session.Publication, 2)
			next := func() *session.Publication {
				t.Helper()
				select {
				case p := <-accepted:
					return p
				case <-time.After(2 * time.Second):
					t.Fatal("the relay did not SUBSCRIBE upstream")
					return nil
				}
			}
			var pub *session.Publication
			switch path {
			case "PUBLISH":
				pub = publishVideoTrack(t, upSess, "cam1", 1)
			case "SUBSCRIBE":
				go func() {
					for alias := uint64(1); ; alias++ {
						r, err := upSess.AcceptRequest(t.Context())
						if err != nil {
							return
						}
						if _, ok := r.First.(*message.Subscribe); !ok {
							continue
						}
						p, err := r.AcceptSubscribe(&message.SubscribeOK{TrackAlias: alias})
						if err != nil {
							return
						}
						accepted <- p
					}
				}()
				publishNS(t, upSess, "video")
				subscribeTo(t, dialAnotherClient(t, upSess), "cam1")
				pub = next()
			}
			acceptForwarded(t, awaitForwarded(t, reqs))
			if err := message.Marshal(pub.Stream, &message.PublishDone{
				StatusCode: moqt.PublishDoneTrackEnded, StreamCount: 1, ErrorReason: "over",
			}); err != nil {
				t.Fatalf("PUBLISH_DONE: %v", err)
			}
			_ = pub.Stream.Close()
			time.Sleep(50 * time.Millisecond)
			switch path {
			case "PUBLISH":
				publishVideoTrack(t, upSess, "cam1", 2)
			case "SUBSCRIBE":
				subscribeTo(t, dialAnotherClient(t, upSess), "cam1")
				next()
			}
			// The stream the PUBLISH_DONE counts ends the hold.
			if err := writeSubgroup(upSess, subgroupHeader(1, 0), 1); err != nil {
				t.Fatalf("late stream: %v", err)
			}
			acceptForwarded(t, awaitForwarded(t, reqs))
		})
	}
}

// TestPublishDone_SlowSubscriberHoldsNoOther: the relay waits for the
// streams an upstream's PUBLISH_DONE counts only until each subscriber's
// stream for them is open, and so counted (§9.9), not until each is
// written: a subscriber that does not read holds no other's PUBLISH_DONE
// back.
func TestPublishDone_SlowSubscriberHoldsNoOther(t *testing.T) {
	t.Parallel()
	upSess, teardown := connectRelay(t, relay.Config{})
	defer teardown()
	pub := publishVideoTrack(t, upSess, "cam1", 1)
	fastSess := dialAnotherClient(t, upSess)
	go drainAll(t.Context(), fastSess)
	fast := subscribeCam1(t, fastSess)
	// The slow subscriber takes its streams and reads none.
	slowSess := dialAnotherClient(t, upSess)
	go func() {
		for {
			if _, err := slowSess.AcceptDataStream(t.Context()); err != nil {
				return
			}
		}
	}()
	subscribeCam1(t, slowSess)
	sg, err := pub.OpenSubgroup(message.SubgroupHeader{SubgroupIDMode: message.SubgroupIDExplicit})
	if err != nil {
		t.Fatalf("OpenSubgroup: %v", err)
	}
	if err := sg.WriteObject(&message.SubgroupObject{Payload: make([]byte, 256<<10)}); err != nil {
		t.Fatalf("WriteObject: %v", err)
	}
	if err := sg.Close(); err != nil {
		t.Fatalf("subgroup Close: %v", err)
	}
	if err := pub.Done(moqt.PublishDoneTrackEnded, "over"); err != nil {
		t.Fatalf("Done: %v", err)
	}
	awaitPromptPublishDone(t, fast)
}

// TestPublishDone_RefusedNotOfferedAgain: a SUBSCRIBE_TRACKS holder that
// refused a forwarded PUBLISH (§3.6) is not offered the track again when one
// of its upstreams ends, nor when a hold ends that told other subscribers
// late: only one whose forwarded publication the hold ended is.
func TestPublishDone_RefusedNotOfferedAgain(t *testing.T) {
	t.Parallel()
	refuse := func(t *testing.T, reqs <-chan *session.Request) {
		t.Helper()
		_ = awaitForwarded(t, reqs).RejectError(moqt.RequestNotSupported, "not wanted")
		// Let the relay end the refused subscription.
		time.Sleep(50 * time.Millisecond)
	}
	t.Run("another upstream", func(t *testing.T) {
		t.Parallel()
		upSess, teardown := connectRelay(t, relay.Config{})
		defer teardown()
		holder := dialAnotherClient(t, upSess)
		reqs := forwardedPublishes(t, holder)
		subscribeTracks(t, holder, ns("video"))
		publishVideoTrack(t, upSess, "cam1", 1)
		refuse(t, reqs)
		other := publishVideoTrack(t, dialAnotherClient(t, upSess), "cam1", 1)
		// The new upstream offers it again, as one did before the hold.
		refuse(t, reqs)
		if err := message.Marshal(other.Stream, &message.PublishDone{
			StatusCode: moqt.PublishDoneTrackEnded, ErrorReason: "over",
		}); err != nil {
			t.Fatalf("PUBLISH_DONE: %v", err)
		}
		_ = other.Stream.Close()
		requireNoForward(t, reqs, "an upstream of a track the holder refused ended")
	})
	t.Run("after a hold", func(t *testing.T) {
		t.Parallel()
		upSess, teardown := connectRelay(t, relay.Config{})
		defer teardown()
		holder := dialAnotherClient(t, upSess)
		reqs := forwardedPublishes(t, holder)
		subscribeTracks(t, holder, ns("video"))
		pub := publishVideoTrack(t, upSess, "cam1", 1)
		refuse(t, reqs)
		subSess := dialAnotherClient(t, upSess)
		go drainAll(t.Context(), subSess)
		subscribeCam1(t, subSess)
		if err := message.Marshal(pub.Stream, &message.PublishDone{
			StatusCode: moqt.PublishDoneTrackEnded, StreamCount: 1, ErrorReason: "over",
		}); err != nil {
			t.Fatalf("PUBLISH_DONE: %v", err)
		}
		_ = pub.Stream.Close()
		time.Sleep(50 * time.Millisecond)
		publishVideoTrack(t, upSess, "cam1", 2)
		refuse(t, reqs)
		// The stream the PUBLISH_DONE counts ends the hold, which tells the
		// subscriber late, not the holder.
		if err := writeSubgroup(upSess, subgroupHeader(1, 0), 1); err != nil {
			t.Fatalf("late stream: %v", err)
		}
		requireNoForward(t, reqs, "a hold ended that did not end the holder's publication")
	})
}

// TestPublishDone_SameAliasDuringHold: a publisher may give the Track's next
// subscription the alias the last one's held streams still use (§3.1), and
// an Object under it "could be for either Subscription" (§3.1.3), so the
// relay waits on neither, as for any shared alias: the subscriber's
// PUBLISH_DONE follows the ended upstream's at once.
func TestPublishDone_SameAliasDuringHold(t *testing.T) {
	t.Parallel()
	for _, path := range []string{"PUBLISH", "SUBSCRIBE"} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			upSess, teardown := connectRelay(t, relay.Config{})
			defer teardown()
			subSess := dialAnotherClient(t, upSess)
			go drainAll(t.Context(), subSess)
			// On the SUBSCRIBE path, the publisher answers each with alias 1.
			accepted := make(chan *session.Publication, 2)
			next := func() *session.Publication {
				t.Helper()
				select {
				case p := <-accepted:
					return p
				case <-time.After(2 * time.Second):
					t.Fatal("the relay did not SUBSCRIBE upstream")
					return nil
				}
			}
			var (
				pub *session.Publication
				sub *session.Subscription
			)
			switch path {
			case "PUBLISH":
				pub = publishVideoTrack(t, upSess, "cam1", 1)
				sub = subscribeCam1(t, subSess)
			case "SUBSCRIBE":
				go func() {
					for {
						r, err := upSess.AcceptRequest(t.Context())
						if err != nil {
							return
						}
						if _, ok := r.First.(*message.Subscribe); !ok {
							continue
						}
						if p, err := r.AcceptSubscribe(&message.SubscribeOK{TrackAlias: 1}); err == nil {
							accepted <- p
						}
					}
				}()
				publishNS(t, upSess, "video")
				sub = subscribeCam1(t, subSess)
				pub = next()
			}
			if err := message.Marshal(pub.Stream, &message.PublishDone{
				StatusCode: moqt.PublishDoneTrackEnded, StreamCount: 1, ErrorReason: "over",
			}); err != nil {
				t.Fatalf("PUBLISH_DONE: %v", err)
			}
			_ = pub.Stream.Close()
			time.Sleep(50 * time.Millisecond)
			switch path {
			case "PUBLISH":
				publishVideoTrack(t, upSess, "cam1", 1)
			case "SUBSCRIBE":
				subscribeTo(t, dialAnotherClient(t, upSess), "cam1")
				next()
			}
			// The stream the PUBLISH_DONE counts comes under the shared alias.
			if err := writeSubgroup(upSess, subgroupHeader(1, 0), 1); err != nil {
				t.Fatalf("late stream: %v", err)
			}
			awaitPromptPublishDone(t, sub)
		})
	}
}

// TestPublishDone_UnknownCountReleasesAlias: a Stream Count the publisher
// was "unable to set" (§9.9) is not waited for, so the alias is not held: a
// stream under it may be the next Track's, which the publisher may bind to
// it once the subscription's streams are closed (§3.1.3), and it does not
// reach the ended Track's subscriber.
func TestPublishDone_UnknownCountReleasesAlias(t *testing.T) {
	t.Parallel()
	const alias = 9
	upSess, teardown := connectRelay(t, relay.Config{})
	defer teardown()
	pub := publishVideoTrack(t, upSess, "cam1", alias)
	subSess := dialAnotherClient(t, upSess)
	groups := make(chan uint64, 4)
	go func() {
		for {
			ds, err := subSess.AcceptDataStream(t.Context())
			if err != nil {
				return
			}
			if in, ok := ds.(*session.IncomingSubgroupStream); ok {
				groups <- in.Header.GroupID
				go func() { _, _ = io.Copy(io.Discard, in) }()
			}
		}
	}()
	sub := subscribeCam1(t, subSess)
	if err := message.Marshal(pub.Stream, &message.PublishDone{
		StatusCode: moqt.PublishDoneTrackEnded, StreamCount: math.MaxUint64, ErrorReason: "over",
	}); err != nil {
		t.Fatalf("PUBLISH_DONE: %v", err)
	}
	_ = pub.Stream.Close()
	time.Sleep(50 * time.Millisecond)
	// cam2's first stream comes before its PUBLISH, and waits for it.
	go sendObjects(upSess, alias, 42, 1)
	time.Sleep(50 * time.Millisecond)
	publishVideoTrack(t, upSess, "cam2", alias)
	select {
	case g := <-groups:
		t.Fatalf("cam1's subscriber got a stream of group %d, cam2's", g)
	case <-time.After(300 * time.Millisecond):
	}
	awaitPromptPublishDone(t, sub)
}
