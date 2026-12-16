package relay_test

import (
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

func TestTrackFlowAcrossRelays(t *testing.T) {
	t.Parallel()
	store := discovery.NewMemoryStore()
	t.Cleanup(func() { store.Close() })
	relays, logs := startPeerRelays(t, store, "origin", "edge")
	origin, edge := relays[0], relays[1]
	pub, p := publishOnRelay(t, origin, "cam1", 7)
	defer pub.Close(moqt.SessionNoError, "done")
	key := track.NewKey(ns("video"), []byte("cam1"))
	if f := edge.r.TrackFlow(key); f.Upstream.Total != 0 || f.Downstream.Total != 0 {
		t.Fatalf("advertisement without subscription: %+v", f)
	}

	sess := dialClient(t, edge)
	defer sess.Close(moqt.SessionNoError, "done")
	sub := subscribeCam1(t, sess)
	only := func(side relay.FlowSide) relay.FlowLeg {
		t.Helper()
		if side.Total != 1 || len(side.Legs) != 1 || side.Legs[0].ID == 0 || !side.Legs[0].Forward {
			t.Fatalf("want one forwarding leg, got %+v", side)
		}
		return side.Legs[0]
	}
	reads := readNextSubgroup(t, sess)
	publishSubgroupWith(t, p, 0, 1, nil)
	if r := awaitSubgroupRead(t, reads); len(r.ids) != 1 {
		t.Fatalf("subscriber got %v, want one object", r.ids)
	}
	o, e := origin.r.TrackFlow(key), edge.r.TrackFlow(key)
	publisher, incoming := only(o.Upstream), only(o.Downstream)
	dialed, subscriber := only(e.Upstream), only(e.Downstream)
	if publisher.Objects != 1 || incoming.Objects != 1 || dialed.Objects != 1 || subscriber.Objects != 1 {
		t.Fatalf("expected one object on every leg: origin %+v, edge %+v", o, e)
	}
	if publisher.PeerRelay || subscriber.PeerRelay || !incoming.PeerRelay || incoming.RelayAddr != "" ||
		!dialed.PeerRelay || dialed.RelayAddr != "origin" {
		t.Fatalf("wrong hop: origin %+v, edge %+v", o, e)
	}
	for _, hop := range []struct {
		r   *relay.Relay
		leg relay.FlowLeg
		up  bool
	}{{origin.r, incoming, false}, {edge.r, dialed, true}} {
		d, ok := hop.r.GetSession(hop.leg.SessionID, 0)
		if !ok || !d.Session.PeerRelay || d.Session.RelayAddr != hop.leg.RelayAddr ||
			len(d.Registrations) != 1 || d.Registrations[0].Upstream != hop.up ||
			d.Registrations[0].Track.Key() != key || d.Registrations[0].Leg != hop.leg {
			t.Fatalf("session for %+v: %+v", hop, d)
		}
	}
	if logs[0].subscribes.Load() != 1 {
		t.Fatal("reading flow must not subscribe")
	}
	e.Downstream.Legs[0].ID = 0
	if _, err := sub.Update(t.Context(), message.Parameters{message.ForwardParam(false)}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		d := edge.r.TrackFlow(key).Downstream
		return len(d.Legs) == 1 && d.Legs[0].ID == subscriber.ID && !d.Legs[0].Forward
	}, "pause missing or ID changed")
	d, ok := edge.r.GetSession(subscriber.SessionID, 0)
	if !ok || len(d.Registrations) != 1 || d.Registrations[0].Leg.Forward ||
		d.Registrations[0].Leg.ID != subscriber.ID {
		t.Fatalf("paused subscriber: %+v", d)
	}
	_ = sub.Close()
	waitFor(t, 2*time.Second, func() bool {
		o, e := origin.r.TrackFlow(key), edge.r.TrackFlow(key)
		return o.Upstream.Total == 1 && o.Downstream.Total == 0 && e.Upstream.Total == 0 && e.Downstream.Total == 0
	}, "ended subscription or hop still reported")
}

func TestReportedRelay(t *testing.T) {
	t.Parallel()
	store := discovery.NewMemoryStore()
	defer store.Close()
	var calls atomic.Int32
	report := func(*session.Session) string {
		calls.Add(1)
		return "edge"
	}
	origin := startTestRelay(t.Context(), relay.Config{
		Discovery: store, RelayAddr: "origin", PeerRelay: isPeerRelay, ReportedRelay: report,
	})
	defer origin.stop(t)
	edge := startTestRelay(t.Context(), relay.Config{
		Discovery: store, RelayAddr: "edge", Dialer: dialerTo(nil, origin),
		PeerRelay: isPeerRelay, ReportedRelay: report,
		UpstreamSessionOptions: func(string) []session.Option {
			return []session.Option{session.WithSetupToken(peerToken)}
		},
	})
	defer edge.stop(t)
	pub, _ := publishOnRelay(t, origin, "cam1", 1)
	defer pub.Close(moqt.SessionNoError, "done")
	local, err := edge.r.Connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close(moqt.SessionNoError, "done")
	subscribeCam1(t, local)
	key := track.NewKey(ns("video"), []byte("cam1"))
	e := edge.r.TrackFlow(key)
	if len(e.Upstream.Legs) != 1 || len(e.Downstream.Legs) != 1 || e.Upstream.Legs[0].RelayAddr != "origin" ||
		e.Upstream.Legs[0].ReportedRelay != "" || e.Downstream.Legs[0].ReportedRelay != "" {
		t.Fatalf("dialled or in-process session: %+v", e)
	}
	f := origin.r.TrackFlow(key)
	if len(f.Upstream.Legs) != 1 || f.Upstream.Legs[0].ReportedRelay != "" || len(f.Downstream.Legs) != 1 {
		t.Fatalf("unexpected registrations: %+v", f)
	}
	leg := f.Downstream.Legs[0]
	d, ok := origin.r.GetSession(leg.SessionID, 0)
	if !leg.PeerRelay || leg.RelayAddr != "" || leg.ReportedRelay != "edge" || !ok ||
		d.Session.RelayAddr != "" || d.Session.ReportedRelay != "edge" || len(d.Registrations) != 1 ||
		d.Registrations[0].Leg != leg || calls.Load() != 1 {
		t.Fatalf("leg %+v, detail %+v, calls %d", leg, d, calls.Load())
	}
}

func TestTrackFlowBounded(t *testing.T) {
	t.Parallel()
	tr := startTestRelay(t.Context(), relay.Config{})
	defer tr.stop(t)
	key := track.NewKey(ns("video"), []byte("cam1"))
	const total = relay.TrackFlowLimit + 1
	for i := range total {
		pub := dialClient(t, tr)
		defer pub.Close(moqt.SessionNoError, "done")
		publishVideoTrack(t, pub, "cam1", uint64(i+1))
	}
	for range total {
		sub := dialClient(t, tr)
		defer sub.Close(moqt.SessionNoError, "done")
		subscribeCam1(t, sub)
	}
	f := tr.r.TrackFlow(key)
	ids := map[uint64]bool{}
	for _, side := range []relay.FlowSide{f.Upstream, f.Downstream} {
		if side.Total != total || len(side.Legs) != relay.TrackFlowLimit {
			t.Fatalf("want %d of %d registrations, got %+v", relay.TrackFlowLimit, total, side)
		}
		for _, leg := range side.Legs {
			if leg.ID == 0 || ids[leg.ID] || leg.PeerRelay || leg.RelayAddr != "" {
				t.Fatalf("unexpected local leg: %+v", leg)
			}
			ids[leg.ID] = true
		}
	}
	other := track.NewKey(ns("vid", "eo"), []byte("cam1"))
	if f := tr.r.TrackFlow(other); f.Upstream.Total != 0 || f.Downstream.Total != 0 {
		t.Fatalf("wrong namespace: %+v", f)
	}
}
