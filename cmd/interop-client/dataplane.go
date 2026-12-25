package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
)

// The deadlines the runner's data-plane conventions set: one for each SETUP
// and each request, and one for delivering and draining the objects.
const (
	phaseTimeout    = 5 * time.Second
	deliveryTimeout = 10 * time.Second
)

// subgroupBasicTuple is data-subgroup-basic's canonical MoQT Test tuple
// (draft-afrind-moq-test), the part of the Track Namespace below the routing
// prefix. The subgroupBasic constants spell out the object set it encodes:
// groups 0-2, each with objects 0-4 on subgroup 0, 2ms apart, object 0 of 64
// bytes and the rest of 32, with no End of Group markers.
var subgroupBasicTuple = wire.Namespace(
	"moq-test-00", "0", "0", "0", "2", "4", "5", "64", "32", "2", "1", "1", "0", "-1", "-1", "0")

const (
	subgroupBasicTrack    = "track"
	subgroupBasicGroups   = 3
	subgroupBasicObjects  = 5
	subgroupBasicInterval = 2 * time.Millisecond
)

// subgroupBasicPayload is the payload of the object with the given ID, in any
// group: MoQT Test fills it with 't'.
func subgroupBasicPayload(object uint64) []byte {
	if object == 0 {
		return bytes.Repeat([]byte{'t'}, 64)
	}
	return bytes.Repeat([]byte{'t'}, 32)
}

// testDataSubgroupBasic follows the runner's procedure: a publisher announces
// a routing prefix unique to the run, a subscriber SUBSCRIBEs a track 16
// namespace fields below it, and the relay must route that SUBSCRIBE to the
// publisher and deliver its three finite groups complete and uncorrupted,
// then PUBLISH_DONE with TRACK_ENDED.
func testDataSubgroupBasic(ctx context.Context, h *harness) error {
	prefix := runNamespace("data-subgroup-basic")
	namespace := slices.Concat(prefix, subgroupBasicTuple)

	pub, err := phase(ctx, "publisher connect", h.connect)
	if err != nil {
		return err
	}
	defer pub.Close(moqt.SessionNoError, "done")
	nsStream, err := phase(ctx, "publisher PUBLISH_NAMESPACE",
		func(ctx context.Context) (*session.NamespacePublication, error) {
			return pub.PublishNamespace(ctx, &message.PublishNamespace{Namespace: prefix})
		})
	if err != nil {
		return err
	}
	defer nsStream.Close()

	// Whichever side fails first cancels the other, and its error is the one
	// reported.
	established := make(chan struct{})
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		if err := publishSubgroupBasic(ctx, pub, namespace, established); err != nil {
			return fmt.Errorf("publisher: %w", err)
		}
		return nil
	})
	g.Go(func() error {
		if err := receiveSubgroupBasic(ctx, h, namespace, established); err != nil {
			return fmt.Errorf("subscriber: %w", err)
		}
		return nil
	})
	return g.Wait()
}

// phase runs one SETUP or request under its own [phaseTimeout].
func phase[T any](ctx context.Context, name string, run func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, phaseTimeout)
	defer cancel()
	v, err := run(ctx)
	if err != nil {
		return v, fmt.Errorf("%s: %w", name, err)
	}
	return v, nil
}

// publishSubgroupBasic answers the SUBSCRIBE the relay routes to pub, waits
// until the downstream subscription is established too, then publishes the
// canonical objects and ends the track.
func publishSubgroupBasic(
	ctx context.Context,
	pub *session.Session,
	namespace wire.TrackNamespace,
	established <-chan struct{},
) error {
	publication, err := acceptSubscribe(ctx, pub, namespace, subgroupBasicTrack)
	if err != nil {
		return err
	}
	// Answers the relay's REQUEST_UPDATEs, a FORWARD change among them.
	go func() { _ = publication.Broker().Serve(ctx, nil) }()

	select {
	case <-established:
	case <-ctx.Done():
		return fmt.Errorf("downstream subscription not established: %w", ctx.Err())
	}

	for group := range uint64(subgroupBasicGroups) {
		sg, err := openSubgroup(ctx, publication, message.SubgroupHeader{GroupID: group})
		if err != nil {
			return fmt.Errorf("open group %d: %w", group, err)
		}
		for object := range uint64(subgroupBasicObjects) {
			if err := sg.WriteObjectAt(object, &message.SubgroupObject{
				Payload: subgroupBasicPayload(object),
			}); err != nil {
				return fmt.Errorf("write object (%d, %d): %w", group, object, err)
			}
			time.Sleep(subgroupBasicInterval)
		}
		if err := sg.Close(); err != nil {
			return fmt.Errorf("finish group %d: %w", group, err)
		}
	}
	// Done counts the streams it opened: Stream Count 3.
	return publication.Done(moqt.PublishDoneTrackEnded, "")
}

// acceptSubscribe accepts the first SUBSCRIBE the relay sends pub, which must
// name exactly the given track, and refuses any other request before it.
func acceptSubscribe(
	ctx context.Context,
	pub *session.Session,
	namespace wire.TrackNamespace,
	name string,
) (*session.Publication, error) {
	for {
		r, err := pub.AcceptRequest(ctx)
		if err != nil {
			return nil, fmt.Errorf("no SUBSCRIBE from the relay: %w", err)
		}
		sub, ok := r.First.(*message.Subscribe)
		if !ok {
			_ = r.RejectError(moqt.RequestNotSupported, "interop-client: the publisher answers SUBSCRIBE only")
			continue
		}
		if !sameNamespace(sub.Namespace, namespace) || string(sub.Name) != name {
			_ = r.RejectError(moqt.RequestDoesNotExist, "interop-client: no such track")
			return nil, fmt.Errorf("relay sent SUBSCRIBE for %s %q, want %s %q",
				sub.Namespace, sub.Name, namespace, name)
		}
		return r.AcceptSubscribe(nil)
	}
}

// openSubgroup opens a subgroup of p, waiting while the relay has the
// subscription paused (§3.1.1). It should not: the downstream SUBSCRIBE is not
// paused, so "the Relay MUST NOT pause when subscribing upstream" (§7.6). But
// the runner's criteria do not cover that, so a relay that resumes in time is
// not failed for it.
func openSubgroup(
	ctx context.Context,
	p *session.Publication,
	header message.SubgroupHeader,
) (*session.OutgoingSubgroupStream, error) {
	for {
		sg, err := p.OpenSubgroup(header)
		if !errors.Is(err, session.ErrForwardPaused) {
			return sg, err
		}
		select {
		case <-time.After(subgroupBasicInterval):
		case <-ctx.Done():
			return nil, errors.Join(err, ctx.Err())
		}
	}
}

// receiveSubgroupBasic SUBSCRIBEs the canonical track on a session of its own,
// closes established once that is answered, and checks what is delivered.
func receiveSubgroupBasic(
	ctx context.Context,
	h *harness,
	namespace wire.TrackNamespace,
	established chan<- struct{},
) error {
	sess, err := phase(ctx, "connect", h.connect)
	if err != nil {
		return err
	}
	defer sess.Close(moqt.SessionNoError, "done")
	// GROUP_ORDER is the only parameter the runner's conventions send.
	sub, err := phase(ctx, "SUBSCRIBE", func(ctx context.Context) (*session.Subscription, error) {
		return sess.Subscribe(ctx, &message.Subscribe{
			Namespace:  namespace,
			Name:       []byte(subgroupBasicTrack),
			Parameters: message.Parameters{message.GroupOrderParam(message.GroupOrderAscending)},
		})
	})
	if err != nil {
		return err
	}
	defer sub.Close()
	close(established)

	return drainSubgroupBasic(ctx, sess, sub)
}

// drainSubgroupBasic reads sub's data streams until the subscription has
// ended and as many streams as its PUBLISH_DONE counts are processed, in
// whichever order those arrive, and requires exactly the canonical objects.
// A relay that cannot count its streams says 2^64 - 1 (§9.9); streams are then
// read until the delivery deadline, as the runner's conventions ask.
func drainSubgroupBasic(ctx context.Context, sess *session.Session, sub *session.Subscription) error {
	ctx, cancel := context.WithTimeout(ctx, deliveryTimeout)
	defer cancel()

	streams := make(chan receivedSubgroup)
	stopped := make(chan error, 1)
	go func() { stopped <- readSubgroups(ctx, sess, sub.TrackAlias(), streams) }()
	ended := make(chan publicationEnd, 1)
	go func() { ended <- awaitPublishDone(ctx, sub) }()

	got := subgroupBasicSet{
		priority: message.TrackDefaultPublisherPriority(sub.OK.TrackProperties),
		seen:     make(map[message.Location]struct{}),
	}
	var done *message.PublishDone
	for processed := uint64(0); done == nil || processed < done.StreamCount; {
		select {
		case s := <-streams:
			if err := got.add(s); err != nil {
				return err
			}
			processed++
		case end := <-ended:
			if end.err != nil && ctx.Err() == nil {
				return end.err
			}
			if end.err != nil {
				continue // the deadline: reported below
			}
			if end.done.StatusCode != moqt.PublishDoneTrackEnded {
				return fmt.Errorf("PUBLISH_DONE status %#x %q, want TRACK_ENDED (%#x)",
					uint64(end.done.StatusCode), end.done.ErrorReason, uint64(moqt.PublishDoneTrackEnded))
			}
			done = end.done
		case err := <-stopped:
			if ctx.Err() == nil {
				return fmt.Errorf("session ended with the track incomplete: %w", err)
			}
		case <-ctx.Done():
			if done != nil && done.StreamCount == math.MaxUint64 {
				return got.complete()
			}
			if done == nil {
				return errors.Join(fmt.Errorf("no PUBLISH_DONE: %w", ctx.Err()), got.complete())
			}
			return errors.Join(fmt.Errorf("read %d of the %d streams PUBLISH_DONE counts: %w",
				processed, done.StreamCount, ctx.Err()), got.complete())
		}
	}
	return got.complete()
}

// publicationEnd is how a subscription's request stream ended: with a
// PUBLISH_DONE, or without one and why.
type publicationEnd struct {
	done *message.PublishDone
	err  error
}

// awaitPublishDone serves sub's request stream until its PUBLISH_DONE.
func awaitPublishDone(ctx context.Context, sub *session.Subscription) publicationEnd {
	var done *message.PublishDone
	err := sub.Broker().Serve(ctx, func(m message.Message) bool {
		var ok bool
		done, ok = m.(*message.PublishDone)
		return !ok
	})
	switch {
	case done != nil:
		return publicationEnd{done: done}
	case err != nil:
		return publicationEnd{err: fmt.Errorf("SUBSCRIBE stream ended before PUBLISH_DONE: %w", err)}
	default:
		return publicationEnd{err: errors.New("SUBSCRIBE stream FIN before PUBLISH_DONE")}
	}
}

// receivedSubgroup is one data stream read to its end: err is nil for a FIN.
type receivedSubgroup struct {
	header  message.SubgroupHeader
	objects []*session.DecodedSubgroupObject
	err     error
}

// readSubgroups accepts sess's data streams until it or ctx ends, reads each
// concurrently, and delivers it on out once it has ended. The session carries
// one subscription, so a stream that is not a subgroup of alias is an error.
func readSubgroups(ctx context.Context, sess *session.Session, alias uint64, out chan<- receivedSubgroup) error {
	for {
		ds, err := sess.AcceptDataStream(ctx)
		if errors.Is(err, session.ErrPaddingStream) {
			continue
		}
		if err != nil {
			return err
		}
		go func() {
			s := readSubgroup(ds, alias)
			select {
			case out <- s:
			case <-ctx.Done():
			}
		}()
	}
}

func readSubgroup(ds session.DataStream, alias uint64) receivedSubgroup {
	in, ok := ds.(*session.IncomingSubgroupStream)
	if !ok || in.Header.TrackAlias != alias {
		ds.Cancel(moqt.StreamResetCancelled)
		return receivedSubgroup{
			err: fmt.Errorf("unexpected data stream %T, want a subgroup of Track Alias %d", ds, alias),
		}
	}
	s := receivedSubgroup{header: in.Header}
	for {
		obj, err := in.ReadDecoded()
		if errors.Is(err, io.EOF) {
			return s
		}
		if err != nil {
			s.err = fmt.Errorf("group %d: stream ended after %d objects: %w", in.Header.GroupID, len(s.objects), err)
			return s
		}
		s.objects = append(s.objects, obj)
	}
}

// subgroupBasicSet collects the canonical objects received.
type subgroupBasicSet struct {
	priority uint8 // of a subgroup whose header carries none (§11.3.1)
	seen     map[message.Location]struct{}
}

// add checks one stream's objects and records them. Objects with a status
// other than Normal are not data: they are allowed, as is the END_OF_GROUP
// bit, unless they rule out an object of the canonical set (§11.1.1, §11.3.1).
func (g *subgroupBasicSet) add(s receivedSubgroup) error {
	if s.err != nil {
		return s.err
	}
	priority := g.priority
	if s.header.InlinePriority {
		priority = s.header.PublisherPriority
	}
	for _, o := range s.objects {
		loc := message.Location{Group: o.GroupID, Object: o.ObjectID}
		canonical := loc.Group < subgroupBasicGroups && loc.Object < subgroupBasicObjects
		if len(o.Payload) == 0 && o.ObjectStatus != message.ObjectStatusNormal {
			// End of Group says nothing of other groups; End of Track rules
			// out every later one too.
			if canonical || (o.ObjectStatus == message.ObjectStatusEndOfTrack && loc.Group < subgroupBasicGroups-1) {
				return fmt.Errorf("object status %#x at (%d, %d) contradicts the published objects",
					o.ObjectStatus, loc.Group, loc.Object)
			}
			continue
		}
		if !canonical {
			return fmt.Errorf("unexpected object (%d, %d)", loc.Group, loc.Object)
		}
		if _, dup := g.seen[loc]; dup {
			return fmt.Errorf("duplicate object (%d, %d)", loc.Group, loc.Object)
		}
		if o.SubgroupID != 0 {
			return fmt.Errorf("object (%d, %d) on subgroup %d, want 0", loc.Group, loc.Object, o.SubgroupID)
		}
		if priority != message.DefaultPublisherPriority {
			return fmt.Errorf("object (%d, %d) has Publisher Priority %d, want %d",
				loc.Group, loc.Object, priority, message.DefaultPublisherPriority)
		}
		if want := subgroupBasicPayload(loc.Object); !bytes.Equal(o.Payload, want) {
			return fmt.Errorf("object (%d, %d) has a corrupt payload: %d bytes, want %d of 't'",
				loc.Group, loc.Object, len(o.Payload), len(want))
		}
		g.seen[loc] = struct{}{}
	}
	if n := len(s.objects); s.header.EndOfGroup && s.header.GroupID < subgroupBasicGroups && n > 0 {
		if last := s.objects[n-1].ObjectID; last < subgroupBasicObjects-1 {
			return fmt.Errorf("group %d: END_OF_GROUP after object %d contradicts the published objects",
				s.header.GroupID, last)
		}
	}
	return nil
}

// complete returns an error naming the canonical objects not received.
func (g *subgroupBasicSet) complete() error {
	var missing []message.Location
	for group := range uint64(subgroupBasicGroups) {
		for object := range uint64(subgroupBasicObjects) {
			loc := message.Location{Group: group, Object: object}
			if _, ok := g.seen[loc]; !ok {
				missing = append(missing, loc)
			}
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing %d of %d objects, by (group, object): %v",
			len(missing), subgroupBasicGroups*subgroupBasicObjects, missing)
	}
	return nil
}
