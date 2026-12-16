package relay_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/relay"
)

func TestSessionInspection(t *testing.T) {
	t.Parallel()
	tr := startTestRelay(t.Context(), relay.Config{})
	defer tr.stop(t)
	r := tr.r
	own, err := r.Connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer own.Close(moqt.SessionNoError, "done")
	waitFor(t, 2*time.Second, func() bool {
		return r.ListSessions(0).Total == 1
	}, "idle in-process session missing")
	idle := r.ListSessions(0).Sessions[0]
	if idle.ID == 0 || !idle.InProcess || idle.PeerRelay || idle.Upstream+idle.Downstream != 0 {
		t.Fatalf("idle: %+v", idle)
	}

	const total = relay.SessionPageLimit + 1
	for i := range total {
		publishVideoTrack(t, own, fmt.Sprintf("cam%d", i+1), uint64(i+1))
	}
	sess := dialClient(t, tr)
	sub := subscribeCam1(t, sess)
	key := track.NewKey(ns("video"), []byte("cam1"))
	f := r.TrackFlow(key)
	in, out := f.Upstream.Legs[0], f.Downstream.Legs[0]
	if in.SessionID != idle.ID || out.SessionID <= in.SessionID {
		t.Fatalf("flow identities: %+v", f)
	}
	page := r.ListSessions(0)
	if page.Total != 2 || page.More || len(page.Sessions) != 2 || page.Sessions[0].Upstream != total ||
		page.Sessions[1].Downstream != 1 || page.Sessions[1].ID != out.SessionID {
		t.Fatalf("session list: %+v", page)
	}
	first, ok := r.GetSession(in.SessionID, 0)
	if !ok || !first.More || len(first.Registrations) != total-1 || first.Session.Age < idle.Age {
		t.Fatalf("first: %+v", first)
	}
	for i, reg := range first.Registrations {
		if string(reg.Track.Name) != fmt.Sprintf("cam%d", i+1) || !reg.Upstream || reg.Leg.SessionID != idle.ID {
			t.Fatalf("registration %d: %+v", i, reg)
		}
	}
	first.Registrations[0].Track.Namespace[0][0] = '!'
	first.Registrations[0].Track.Name[0] = '!'
	again, _ := r.GetSession(in.SessionID, 0)
	if again.Registrations[0].Track.Key() != key {
		t.Fatal("returned name aliases registry")
	}
	next, _ := r.GetSession(idle.ID, first.Registrations[total-2].Leg.ID)
	if next.More || len(next.Registrations) != 1 || next.Session.Upstream != total ||
		string(next.Registrations[0].Track.Name) != fmt.Sprintf("cam%d", total) {
		t.Fatalf("next: %+v", next)
	}
	d, ok := r.GetSession(out.SessionID, 0)
	if !ok || len(d.Registrations) != 1 || d.Registrations[0].Upstream || d.Registrations[0].Leg != out {
		t.Fatalf("downstream: %+v", d)
	}
	_ = sub.Close()
	waitFor(t, 2*time.Second, func() bool {
		d, ok := r.GetSession(out.SessionID, 0)
		return ok && d.Session.Downstream == 0 && len(d.Registrations) == 0
	}, "closed subscription still attributed")
	_ = sess.Close(moqt.SessionNoError, "done")
	waitFor(t, 2*time.Second, func() bool {
		_, ok := r.GetSession(out.SessionID, 0)
		return !ok && r.ListSessions(0).Total == 1
	}, "closed session retained")
}

func TestSessionInspectionPages(t *testing.T) {
	t.Parallel()
	tr := startTestRelay(t.Context(), relay.Config{})
	defer tr.stop(t)
	const total = relay.SessionPageLimit + 1
	for range total {
		s := dialClient(t, tr)
		defer s.Close(moqt.SessionNoError, "done")
	}
	waitFor(t, 2*time.Second, func() bool {
		return tr.r.ListSessions(0).Total == total
	}, "not all session handlers are running")
	page := tr.r.ListSessions(0)
	if !page.More || len(page.Sessions) != total-1 {
		t.Fatalf("first: %+v", page)
	}
	var last uint64
	for _, s := range page.Sessions {
		if s.ID <= last || s.InProcess || s.PeerRelay || s.RelayAddr != "" {
			t.Fatalf("unexpected session after %d: %+v", last, s)
		}
		last = s.ID
	}
	page = tr.r.ListSessions(last)
	if page.Total != total || page.More || len(page.Sessions) != 1 || page.Sessions[0].ID <= last {
		t.Fatalf("next: %+v", page)
	}
	end := tr.r.ListSessions(page.Sessions[0].ID)
	if end.Total != total || end.More || len(end.Sessions) != 0 {
		t.Fatalf("past last session: %+v", end)
	}
}
