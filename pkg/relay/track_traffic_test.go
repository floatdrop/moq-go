package relay_test

import (
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/relay"
)

func TestTrackTrafficDatagrams(t *testing.T) {
	t.Parallel()
	tr := startTestRelay(t.Context(), relay.Config{})
	defer tr.stop(t)
	pub := dialClient(t, tr)
	defer pub.Close(moqt.SessionNoError, "done")
	publishVideoTrack(t, pub, "cam1", 7)
	key := track.NewKey(ns("video"), []byte("cam1"))
	start := tr.r.TrackFlow(key).Traffic
	if start == nil || start.Epoch == 0 || start.Received != 0 {
		t.Fatalf("new track: %+v", start)
	}

	one, two := dialClient(t, tr), dialClient(t, tr)
	defer one.Close(moqt.SessionNoError, "done")
	defer two.Close(moqt.SessionNoError, "done")
	subscribeCam1(t, one)
	subscribeCam1(t, two)
	for _, id := range []uint64{1, 1, 2} {
		if err := pub.SendDatagram(&message.ObjectDatagram{
			Type: message.DatagramEndOfGroupBit, TrackAlias: 7, GroupID: id, ObjectPayload: []byte("frame"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, time.Second, func() bool {
		f := tr.r.TrackFlow(key)
		return f.Traffic.Queued == 4 && f.Downstream.Legs[0].Objects == 2 && f.Downstream.Legs[1].Objects == 2
	}, "two subscribers should each queue both distinct objects")
	f := tr.r.TrackFlow(key)
	a := f.Traffic
	if a.Received != 2 || a.PayloadBytes != 10 || f.Upstream.Legs[0].Objects != 2 ||
		a.Dropped != 0 || a.Epoch != start.Epoch || a.Elapsed <= start.Elapsed ||
		a.LastObjectAgo < 0 || a.LastObjectAgo > a.Elapsed-start.Elapsed {
		t.Fatalf("deduplication and fanout: %+v, %+v", a, f)
	}
	if other := tr.r.TrackFlow(track.NewKey(ns("video", "2"), []byte("cam1"))); other.Traffic != nil {
		t.Fatalf("another namespace got %+v", other.Traffic)
	}
}

func TestTrackTrafficLifetime(t *testing.T) {
	t.Parallel()
	tr := startTestRelay(t.Context(), relay.Config{})
	defer tr.stop(t)
	pub := dialClient(t, tr)
	defer pub.Close(moqt.SessionNoError, "done")
	first := publishVideoTrack(t, pub, "cam1", 7)
	second := publishVideoTrack(t, pub, "cam1", 7)
	key := track.NewKey(ns("video"), []byte("cam1"))
	publishObjects(t, pub, 7, 0, 1)
	waitFor(t, time.Second, func() bool {
		return tr.r.TrackFlow(key).Traffic.Received == 1
	}, "object without subscribers not counted")
	f := tr.r.TrackFlow(key)
	if len(f.Upstream.Legs) != 2 || f.Traffic.Queued != 0 {
		t.Fatalf("unexpected flow: %+v", f)
	}
	for _, leg := range f.Upstream.Legs {
		if !leg.Shared || leg.Objects != 0 {
			t.Fatalf("credited shared alias to %+v", leg)
		}
	}
	_ = first.Close()
	_ = second.Close()
	waitFor(t, time.Second, func() bool {
		return tr.r.TrackFlow(key).Traffic == nil
	}, "track retained")
	publishVideoTrack(t, pub, "cam1", 9)
	if a := tr.r.TrackFlow(key).Traffic; a.Epoch == f.Traffic.Epoch || a.Received != 0 {
		t.Fatalf("recreated track inherited counters: %+v", a)
	}
}

func TestTrackTrafficStreamReset(t *testing.T) {
	t.Parallel()
	tr := startTestRelay(t.Context(), relay.Config{})
	defer tr.stop(t)
	pub, p := publishOnRelay(t, tr, "cam1", 7)
	defer pub.Close(moqt.SessionNoError, "done")
	sub := dialClient(t, tr)
	defer sub.Close(moqt.SessionNoError, "done")
	subscribeCam1(t, sub)
	reads := readNextSubgroup(t, sub)
	sg, err := p.OpenSubgroup(message.SubgroupHeader{SubgroupIDMode: message.SubgroupIDExplicit})
	if err != nil {
		t.Fatal(err)
	}
	if err := sg.WriteObject(&message.SubgroupObject{Payload: []byte("only")}); err != nil {
		t.Fatal(err)
	}
	sg.Cancel(moqt.StreamResetCancelled)
	awaitSubgroupRead(t, reads)
	f := tr.r.TrackFlow(track.NewKey(ns("video"), []byte("cam1")))
	if a := f.Traffic; a.Received != 1 || a.PayloadBytes != 4 || a.StreamResets != 1 || a.SlowResets != 0 ||
		f.Downstream.Legs[0].StreamResets != 1 || f.Upstream.Legs[0].Objects != 1 {
		t.Fatalf("stream reset: %+v, %+v", a, f)
	}
}

func TestTrackTrafficSlowReader(t *testing.T) {
	t.Parallel()
	tr := startTestRelay(t.Context(), relay.Config{SendQueueSize: 1, MaxDropsBeforeReset: 1})
	defer tr.stop(t)
	pub, p := publishOnRelay(t, tr, "cam1", 7)
	defer pub.Close(moqt.SessionNoError, "done")
	sub := dialClient(t, tr)
	defer sub.Close(moqt.SessionNoError, "done")
	subscribeCam1(t, sub)
	key := track.NewKey(ns("video"), []byte("cam1"))
	publishSubgroupWith(t, p, 0, 10, nil)
	waitFor(t, 2*time.Second, func() bool {
		f := tr.r.TrackFlow(key)
		return f.Traffic.Received == 10 && f.Traffic.Dropped >= 2
	}, "stalled reader should overflow")
	_, _ = readUntilEnd(t, sub)
	waitFor(t, 2*time.Second, func() bool {
		f := tr.r.TrackFlow(key)
		return f.Downstream.Total == 0 && f.Traffic.Dropped >= 2 && f.Traffic.SlowResets == 1
	}, "slow-reader reset must outlive the subscriber")
}
