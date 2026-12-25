package main

import (
	"context"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/session/quicconn"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
)

// scriptedTrackRelay is a relay that answers every SUBSCRIBE with SUBSCRIBE_OK
// and then runs play, whatever is published. It returns its moqt:// URL.
func scriptedTrackRelay(t *testing.T, play func(*session.Publication)) string {
	t.Helper()
	l := quicconn.NewListener(listenQUIC(t))
	go func() {
		for {
			conn, err := l.Accept(t.Context())
			if err != nil {
				return
			}
			go func() {
				sess, err := session.Server(t.Context(), conn)
				if err != nil {
					return
				}
				for {
					r, err := sess.AcceptRequest(t.Context())
					if err != nil {
						return
					}
					if p, err := r.AcceptSubscribe(nil); err == nil {
						play(p)
					}
				}
			}()
		}
	}()
	return "moqt://" + l.Addr().String()
}

// sendGroups sends the canonical groups [from, to), each on a stream of its own.
func sendGroups(p *session.Publication, from, to uint64) {
	for group := from; group < to; group++ {
		sg, err := p.OpenSubgroup(message.SubgroupHeader{GroupID: group})
		if err != nil {
			return
		}
		for object := range uint64(subgroupBasicObjects) {
			_ = sg.WriteObjectAt(object, &message.SubgroupObject{Payload: subgroupBasicPayload(object)})
		}
		_ = sg.Close()
	}
}

// publishDone writes a PUBLISH_DONE and leaves the publication open, so that
// streams can still follow it.
func publishDone(p *session.Publication, status moqt.PublishDoneCode, streams uint64) {
	_ = message.Marshal(p, &message.PublishDone{StatusCode: status, StreamCount: streams})
}

// receiveFrom runs the subscriber side of data-subgroup-basic against relayURL.
func receiveFrom(ctx context.Context, relayURL string) error {
	return receiveSubgroupBasic(ctx, &harness{relayURL: relayURL, insecure: true},
		slices.Concat(runNamespace("data-subgroup-basic"), subgroupBasicTuple), make(chan struct{}))
}

// TestSubgroupBasicSubscriber: the subscriber takes PUBLISH_DONE and the data
// streams in either order, and passes only once the streams it counts have
// arrived with the whole object set and TRACK_ENDED.
func TestSubgroupBasicSubscriber(t *testing.T) {
	for _, tc := range []struct {
		name string
		play func(*session.Publication)
		want string // in the error; "" for a pass
	}{
		{"streams then PUBLISH_DONE", func(p *session.Publication) {
			sendGroups(p, 0, 3)
			publishDone(p, moqt.PublishDoneTrackEnded, 3)
		}, ""},
		{"PUBLISH_DONE before the streams", func(p *session.Publication) {
			publishDone(p, moqt.PublishDoneTrackEnded, 3)
			sendGroups(p, 0, 3)
		}, ""},
		{"a group never sent", func(p *session.Publication) {
			sendGroups(p, 0, 2)
			publishDone(p, moqt.PublishDoneTrackEnded, 2)
		}, "missing 5 of 15"},
		{"a group sent twice", func(p *session.Publication) {
			sendGroups(p, 0, 3)
			sendGroups(p, 2, 3)
			publishDone(p, moqt.PublishDoneTrackEnded, 4)
		}, "duplicate object"},
		{"another status", func(p *session.Publication) {
			sendGroups(p, 0, 3)
			publishDone(p, moqt.PublishDoneInternalError, 3)
		}, "want TRACK_ENDED"},
		{"FIN without PUBLISH_DONE", func(p *session.Publication) {
			sendGroups(p, 0, 3)
			_ = p.Stream.Close()
		}, "before PUBLISH_DONE"},
		{"a stream reset", func(p *session.Publication) {
			sendGroups(p, 0, 2)
			sg, err := p.OpenSubgroup(message.SubgroupHeader{GroupID: 2})
			if err != nil {
				return
			}
			_ = sg.WriteObjectAt(0, &message.SubgroupObject{Payload: subgroupBasicPayload(0)})
			sg.MarkReliable()
			sg.Cancel(moqt.StreamResetInternalError)
			publishDone(p, moqt.PublishDoneTrackEnded, 3)
		}, "group 2: stream ended"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkError(t, receiveFrom(t.Context(), scriptedTrackRelay(t, tc.play)), tc.want)
		})
	}
}

// TestSubgroupBasicUnknownStreamCount: a relay may be unable to count its
// streams and say 2^64 - 1 (§9.9). The object set then decides, once the
// deadline has passed: here the caller's, sooner than the delivery deadline.
func TestSubgroupBasicUnknownStreamCount(t *testing.T) {
	for _, tc := range []struct {
		name   string
		groups uint64
		want   string
	}{
		{"complete", 3, ""},
		{"incomplete", 2, "missing 5 of 15"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			checkError(t, receiveFrom(ctx, scriptedTrackRelay(t, func(p *session.Publication) {
				publishDone(p, moqt.PublishDoneTrackEnded, math.MaxUint64)
				sendGroups(p, 0, tc.groups)
			})), tc.want)
		})
	}
}

// TestSubgroupBasicObjects: each way one stream can differ from the canonical
// group fails, and the variation the runner's conventions permit does not.
func TestSubgroupBasicObjects(t *testing.T) {
	type stream = receivedSubgroup
	status := func(group, object, status uint64) *session.DecodedSubgroupObject {
		return &session.DecodedSubgroupObject{GroupID: group, ObjectID: object, ObjectStatus: status}
	}
	for _, tc := range []struct {
		name   string
		change func(*stream) // of group 1
		want   string
	}{
		{"canonical", func(*stream) {}, ""},
		{"inline priority 128", func(s *stream) {
			s.header.InlinePriority, s.header.PublisherPriority = true, 128
		}, ""},
		{"End of Group after the last object", func(s *stream) {
			s.objects = append(s.objects, status(1, 5, message.ObjectStatusEndOfGroup))
		}, ""},
		{"END_OF_GROUP bit", func(s *stream) { s.header.EndOfGroup = true }, ""},
		{"End of Track after the last group", func(s *stream) {
			s.objects = append(s.objects, status(3, 0, message.ObjectStatusEndOfTrack))
		}, ""},

		{"another priority", func(s *stream) {
			s.header.InlinePriority, s.header.PublisherPriority = true, 127
		}, "Publisher Priority 127"},
		{"another subgroup", func(s *stream) { s.objects[2].SubgroupID = 1 }, "on subgroup 1"},
		{"a wrong byte", func(s *stream) { s.objects[3].Payload[31] = 'T' }, "corrupt payload"},
		{"a truncated payload", func(s *stream) { s.objects[0].Payload = s.objects[0].Payload[:63] }, "corrupt payload"},
		{"an empty Normal object", func(s *stream) { s.objects[4].Payload = nil }, "corrupt payload"},
		{"a repeated object", func(s *stream) { s.objects = append(s.objects, s.objects[4]) }, "duplicate object (1, 4)"},
		{"an extra object", func(s *stream) { s.objects[4].ObjectID = 5 }, "unexpected object (1, 5)"},
		{"an extra group", func(s *stream) { s.objects[4].GroupID = 3 }, "unexpected object (3, 4)"},
		{"a missing object", func(s *stream) { s.objects = s.objects[:4] }, "missing 1 of 15"},
		{"End of Group before the last object", func(s *stream) {
			s.objects = append(s.objects, status(1, 4, message.ObjectStatusEndOfGroup))
		}, "contradicts"},
		{"END_OF_GROUP bit before the last object", func(s *stream) {
			s.header.EndOfGroup, s.objects = true, s.objects[:4]
		}, "contradicts"},
		{"End of Track before the last group", func(s *stream) {
			s.objects = append(s.objects, status(1, 5, message.ObjectStatusEndOfTrack))
		}, "contradicts"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := subgroupBasicSet{
				priority: message.DefaultPublisherPriority,
				seen:     make(map[message.Location]struct{}),
			}
			var err error
			for group := range uint64(subgroupBasicGroups) {
				s := stream{header: message.SubgroupHeader{GroupID: group}}
				for object := range uint64(subgroupBasicObjects) {
					s.objects = append(s.objects, &session.DecodedSubgroupObject{
						GroupID: group, ObjectID: object, Payload: subgroupBasicPayload(object),
					})
				}
				if group == 1 {
					tc.change(&s)
				}
				if err = got.add(s); err != nil {
					break
				}
			}
			if err == nil {
				err = got.complete()
			}
			checkError(t, err, tc.want)
		})
	}
}

// TestSubgroupBasicEndOfTrackStream: a relay may end the track on a stream of
// the group after the last, with the END_OF_GROUP bit. That rules out no
// published object, so it is no error.
func TestSubgroupBasicEndOfTrackStream(t *testing.T) {
	got := subgroupBasicSet{seen: make(map[message.Location]struct{})}
	if err := got.add(receivedSubgroup{
		header: message.SubgroupHeader{GroupID: subgroupBasicGroups, EndOfGroup: true},
		objects: []*session.DecodedSubgroupObject{
			{GroupID: subgroupBasicGroups, ObjectStatus: message.ObjectStatusEndOfTrack},
		},
	}); err != nil {
		t.Fatal(err)
	}
}

// TestSubgroupBasicNeedsTheFullNamespace: the publisher fails the test when
// the SUBSCRIBE the relay routes to it names any track but the subscribed one,
// here the routing prefix without the tuple.
func TestSubgroupBasicNeedsTheFullNamespace(t *testing.T) {
	namespace := slices.Concat(wire.Namespace("moq-test", "data-subgroup-basic", "run"), subgroupBasicTuple)
	accepted := make(chan error, 1)
	l := quicconn.NewListener(listenQUIC(t))
	go func() {
		conn, err := l.Accept(t.Context())
		if err != nil {
			accepted <- err
			return
		}
		sess, err := session.Server(t.Context(), conn)
		if err != nil {
			accepted <- err
			return
		}
		_, err = acceptSubscribe(t.Context(), sess, namespace, subgroupBasicTrack)
		accepted <- err
	}()

	h := &harness{relayURL: "moqt://" + l.Addr().String(), insecure: true}
	sess, err := h.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close(moqt.SessionNoError, "done")
	if _, err := sess.Subscribe(t.Context(), &message.Subscribe{
		Namespace: namespace[:3], Name: []byte(subgroupBasicTrack),
	}); err == nil {
		t.Error("SUBSCRIBE for the bare routing prefix was accepted")
	}
	checkError(t, <-accepted, "relay sent SUBSCRIBE for")
}

// checkError fails t unless err contains want, or is nil where want is "".
func checkError(t *testing.T, err error, want string) {
	t.Helper()
	switch {
	case want == "" && err != nil:
		t.Fatalf("got error %q, want a pass", err)
	case want != "" && err == nil:
		t.Fatalf("passed, want an error with %q", want)
	case want != "" && !strings.Contains(err.Error(), want):
		t.Fatalf("got error %q, want one with %q", err, want)
	}
}
