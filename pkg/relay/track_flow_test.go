package relay_test

import (
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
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
	_ = sub.Close()
	waitFor(t, 2*time.Second, func() bool {
		o, e := origin.r.TrackFlow(key), edge.r.TrackFlow(key)
		return o.Upstream.Total == 1 && o.Downstream.Total == 0 && e.Upstream.Total == 0 && e.Downstream.Total == 0
	}, "ended subscription or hop still reported")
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
