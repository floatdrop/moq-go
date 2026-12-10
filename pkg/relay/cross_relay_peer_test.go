package relay_test

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/relay"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"
)

// Config.PeerRelay: a peer relay's request is served from the relay's own
// publishers only, so relays that both advertise a namespace do not ask each
// other for its tracks without end (§4.1).

// peerToken is what the relays here send each other in SETUP: Token Type 0
// is "negotiated out-of-band" (§8.9).
var peerToken = message.Token{AliasType: message.AliasTypeUseValue, TokenValue: []byte("peer-relay")}

// isPeerRelay is the relays' Config.PeerRelay: a session whose SETUP carried
// peerToken.
func isPeerRelay(sess *session.Session) bool {
	return slices.ContainsFunc(sess.SetupTokens(), func(tok session.ResolvedToken) bool {
		return tok.Type == peerToken.TokenType && string(tok.Value) == string(peerToken.TokenValue)
	})
}

// requestLog is an Authorizer that counts the requests a relay is sent.
type requestLog struct {
	relay.AllowAllAuthorizer

	subscribes, fetches, statuses atomic.Int32
}

func (l *requestLog) AuthorizeSubscribe(context.Context, *session.Session, *message.Subscribe) error {
	l.subscribes.Add(1)
	return nil
}

func (l *requestLog) AuthorizeFetch(context.Context, *session.Session, *message.Fetch) error {
	l.fetches.Add(1)
	return nil
}

func (l *requestLog) AuthorizeTrackStatus(context.Context, *session.Session, *message.TrackStatus) error {
	l.statuses.Add(1)
	return nil
}

// startPeerRelays starts a relay at each of addrs, all sharing store and
// dialing one another, each marking the sessions it dials with peerToken and
// taking a session so marked for a peer relay's. Each counts its requests in
// its log. They stop at cleanup.
func startPeerRelays(t *testing.T, store discovery.DiscoveryStore, addrs ...string) ([]*testRelay, []*requestLog) {
	t.Helper()
	var (
		mu     sync.Mutex
		relays []*testRelay
	)
	dial := func(ctx context.Context, addr string) (session.Conn, error) {
		mu.Lock()
		all := slices.Clone(relays)
		mu.Unlock()
		return dialerTo(nil, all...)(ctx, addr)
	}
	logs := make([]*requestLog, len(addrs))
	for i, addr := range addrs {
		logs[i] = &requestLog{}
		tr := startTestRelay(t.Context(), relay.Config{
			Discovery: store, RelayAddr: addr, Dialer: dial, Authorizer: logs[i],
			UpstreamSessionOptions: func(string) []session.Option {
				return []session.Option{session.WithSetupToken(peerToken)}
			},
			PeerRelay: isPeerRelay,
		})
		mu.Lock()
		relays = append(relays, tr)
		mu.Unlock()
	}
	t.Cleanup(func() {
		for _, tr := range relays {
			tr.stop(t)
		}
	})
	return relays, logs
}

// decliningPublisher dials a publisher of video into tr that refuses every
// request with DOES_NOT_EXIST, and counts them.
func decliningPublisher(t *testing.T, tr *testRelay) *atomic.Int32 {
	t.Helper()
	sess := dialClient(t, tr)
	publishNS(t, sess, "video")
	var n atomic.Int32
	go func() {
		for {
			req, err := sess.AcceptRequest(t.Context())
			if err != nil {
				return
			}
			n.Add(1)
			_ = req.RejectError(moqt.RequestDoesNotExist, "not published here")
		}
	}()
	t.Cleanup(func() { _ = sess.Close(0, "done") })
	return &n
}

// TestCrossRelay_PeerRelaysNoLoop: two relays that both advertise video,
// neither carrying video/cam1, answer a SUBSCRIBE for it with DOES_NOT_EXIST,
// each asking its own publisher once: a relay asks the other, which asks
// only its publisher, not the first relay back.
func TestCrossRelay_PeerRelaysNoLoop(t *testing.T) {
	t.Parallel()
	store := discovery.NewMemoryStore()
	defer store.Close()
	relays, _ := startPeerRelays(t, store, "relay-A", "relay-B")
	pubA, pubB := decliningPublisher(t, relays[0]), decliningPublisher(t, relays[1])

	sub := dialClient(t, relays[0])
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := sub.Subscribe(ctx, &message.Subscribe{Namespace: ns("video"), Name: []byte("cam1")})
	if ctx.Err() != nil {
		t.Fatal("no answer within 5s: the relays ask each other for the track without end")
	}
	requireRejectedWithCode(t, err, moqt.RequestDoesNotExist)
	if a, b := pubA.Load(), pubB.Load(); a != 1 || b != 1 {
		t.Errorf("the publishers were asked %d and %d times, want once each", a, b)
	}
}

// TestCrossRelay_PeerRelayAsksNoOtherRelay: a relay asked by a peer relay
// asks its own publisher, and no relay Discovery resolves. relay-A asks
// relay-B and relay-C, which both advertise video; relay-B's publisher does
// not carry video/cam1, relay-C's does, and only relay-A asks relay-C.
func TestCrossRelay_PeerRelayAsksNoOtherRelay(t *testing.T) {
	t.Parallel()
	store := discovery.NewMemoryStore()
	defer store.Close()
	relays, logs := startPeerRelays(t, store, "relay-A", "relay-B", "relay-C")
	pubB := decliningPublisher(t, relays[1])
	pubC, _ := publishOnRelay(t, relays[2], "cam1", 7)
	defer pubC.Close(0, "done")

	// A's SUBSCRIBE_OK comes once every relay it asked has answered.
	subscribeCam1(t, dialClient(t, relays[0]))
	if n := pubB.Load(); n != 1 {
		t.Errorf("relay-B's publisher was asked %d times, want once", n)
	}
	if n := logs[2].subscribes.Load(); n != 1 {
		t.Errorf("relay-C was sent %d SUBSCRIBEs, want 1, relay-A's", n)
	}
}

// TestCrossRelay_PeerRelayTrackStatus: TRACK_STATUS follows SUBSCRIBE's
// candidates, so a peer relay's goes to no other relay; and a client's does
// not join the round a peer relay's started, which leaves relays out.
func TestCrossRelay_PeerRelayTrackStatus(t *testing.T) {
	t.Parallel()
	store := discovery.NewMemoryStore()
	defer store.Close()
	relays, logs := startPeerRelays(t, store, "relay-A", "relay-B", "relay-C")
	// relay-B's publisher holds each TRACK_STATUS until release, then
	// declines it.
	release := make(chan struct{})
	pubB := dialClient(t, relays[1])
	publishNS(t, pubB, "video")
	asked := answerTrackStatus(t, pubB, func(req *session.Request) {
		go func() {
			<-release
			_ = req.RejectError(moqt.RequestDoesNotExist, "not published here")
		}()
	})
	pubC, _ := publishOnRelay(t, relays[2], "cam1", 7)
	defer pubC.Close(0, "done")

	status := func(tr *testRelay) <-chan error {
		done := make(chan error, 1)
		sess := dialClient(t, tr)
		go func() {
			_, err := trackStatusCam1(t, sess)
			done <- err
		}()
		return done
	}
	atA := status(relays[0])
	waitFor(t, 2*time.Second, func() bool { return asked.Load() == 1 }, "relay-B never asked its publisher for relay-A")
	atB := status(relays[1])
	waitFor(t, 2*time.Second, func() bool { return asked.Load() == 2 },
		"a client's TRACK_STATUS at relay-B joined the round relay-A's started")
	close(release)
	for at, done := range map[string]<-chan error{"relay-A": atA, "relay-B": atB} {
		if err := <-done; err != nil {
			t.Errorf("TRACK_STATUS at %s: %v, want relay-C's answer", at, err)
		}
	}
	if n := logs[2].statuses.Load(); n != 2 {
		t.Errorf("relay-C was sent %d TRACK_STATUSes, want 2, relay-A's and relay-B's for its client", n)
	}
}

// TestCrossRelay_PeerRelayFetch: a relay that carries a track from another
// relay answers a peer relay's FETCH from its cache alone, where it stitches
// a client's from that relay (§7.4).
func TestCrossRelay_PeerRelayFetch(t *testing.T) {
	t.Parallel()
	store := discovery.NewMemoryStore()
	defer store.Close()
	relays, logs := startPeerRelays(t, store, "relay-B", "relay-C")
	pubC, _ := publishOnRelay(t, relays[1], "cam1", 7)
	defer pubC.Close(0, "done")
	const sgCount = 3
	publishObjects(t, pubC, 7, 0, sgCount)
	waitRelayLargest(t, pubC, ns("video"), []byte("cam1"), 0, sgCount-1)

	// relay-B takes the track from relay-C, past the objects published.
	sub := dialClient(t, relays[0])
	subscribeCam1(t, sub)

	conn, err := relays[0].l.Dial()
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	peer, err := session.Client(t.Context(), conn, session.WithSetupToken(peerToken))
	if err != nil {
		t.Fatalf("session.Client: %v", err)
	}
	defer peer.Close(0, "done")

	objects := func(sess *session.Session) int {
		t.Helper()
		req, err := sess.Fetch(t.Context(), &message.Fetch{
			Namespace: ns("video"),
			Name:      []byte("cam1"),
			Parameters: message.Parameters{
				message.GroupOrderParam(message.GroupOrderAscending),
				message.RelativeStartFilter(1),
			},
		})
		if err != nil {
			t.Fatalf("FETCH: %v", err)
		}
		defer req.Close()
		n := 0
		for _, obj := range readFetchResponse(t, sess, message.GroupOrderAscending, 3*time.Second) {
			if !obj.EndOfNonExistentRange && !obj.EndOfUnknownRange {
				n++
			}
		}
		return n
	}
	if n := objects(peer); n != 0 || logs[1].fetches.Load() != 0 {
		t.Errorf("the peer relay's FETCH got %d objects, relay-C %d FETCHes; want none from relay-C",
			n, logs[1].fetches.Load())
	}
	if n := objects(sub); n != sgCount || logs[1].fetches.Load() != 1 {
		t.Errorf("the client's FETCH got %d objects, relay-C %d FETCHes; want %d stitched from relay-C",
			n, logs[1].fetches.Load(), sgCount)
	}
}
