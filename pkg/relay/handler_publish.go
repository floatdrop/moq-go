package relay

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"

	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/relay/internal/registry"
)

// handlePublish implements PUBLISH (§7.6, §9.8):
//
//  1. Authorize.
//  2. Register an [registry.UpstreamSub] in the registry.TrackRegistry (born
//     [registry.SubEstablished]).
//  3. Capture the publisher's Track Properties on the entry (§7.7).
//  4. Reply REQUEST_OK.
//  5. Forward the PUBLISH to every downstream SUBSCRIBE_TRACKS holder
//     whose prefix matches the track's namespace (§7.6: relay MUST send
//     PUBLISH to each matching SUBSCRIBE_TRACKS holder).
//  6. Register the publisher's Track Alias as an inbound alias so the
//     fanout path can map it back to the track.
//  7. Block reading the request stream until the publisher cancels;
//     unregister on exit.
//
// testHookAfterAliasRegistered, when set by a test, runs once a Track Alias is
// routable and before the upstream is registered, to hold that window open.
var testHookAfterAliasRegistered atomic.Pointer[func(track.FullTrackName)]

func (h *sessionHandler) handlePublish(ctx context.Context, req *session.Request, msg *message.Publish) {
	h.log.LogAttrs(ctx, slog.LevelDebug, "PUBLISH received",
		slog.String("namespace", fmt.Sprintf("%v", msg.Namespace)),
		slog.String("name", string(msg.Name)),
		slog.Uint64("alias", msg.TrackAlias))

	// §3.7: refuse an unknown Mandatory Track Property. Unparseable Track
	// Properties are refused with INTERNAL_ERROR, since §12.3 defines
	// MALFORMED_TRACK only for FETCH (see [session.TrackPropertiesRejectCode]).
	// AcceptRequest has closed the session on a session-fatal value (§10.5,
	// §10.6).
	if err := h.sess.CheckTrackProperties(msg.TrackProperties, "PUBLISH"); err != nil {
		_ = req.RejectError(session.TrackPropertiesRejectCode(err), err.Error())
		return
	}

	if err := h.auth.AuthorizePublish(ctx, h.sess, msg); err != nil {
		h.rejectAuth(ctx, req, "Publish", err)
		return
	}

	fullName := track.FullTrackName{Namespace: msg.Namespace, Name: msg.Name}

	// Create the entry before the alias becomes routable: objects may arrive
	// "possibly before PUBLISH_OK" (§9.8), and runFanout resets streams for
	// a track with no entry.
	_, createdEntry := h.tracks.GetOrCreateNew(fullName)

	// §3.1.3: register the publisher's chosen alias so the fanout path can map
	// it back to the track. A duplicate closed the session.
	if err := h.sess.RegisterInboundTrack(msg.TrackAlias, fullName.Key(), msg.TrackProperties); err != nil {
		h.log.LogAttrs(ctx, slog.LevelDebug, "PUBLISH alias registration failed",
			slog.String("err", err.Error()))
		if createdEntry {
			h.tracks.DeleteIfUnused(fullName)
		}
		return
	}
	// Held past the PUBLISH's end for the streams still coming (§9.9; see
	// [awaitLateStreams]).
	bound, _ := h.sess.LookupInboundTrack(msg.TrackAlias)
	release := h.sess.HoldInboundTrackAlias(msg.TrackAlias)
	input := h.tracks.HoldStreams(h.sess, bound.Binding)
	if hook := testHookAfterAliasRegistered.Load(); hook != nil {
		(*hook)(fullName)
	}

	// The publisher sent the PUBLISH, so it may send REQUEST_UPDATE (§9.5),
	// in the scope an accepted PUBLISH's publisher has.
	broker := h.sess.NewRequestBroker(req.Stream)
	broker.PeerMessages(true, true)
	broker.UpdateScope(message.ScopeUpdateFromPublisher)
	sub := registry.NewUpstreamSub(h.allocSubID(), h.sess, req.Stream, broker, msg.TrackAlias, msg.RequestID)
	sub.Input = input
	// §3.1.1: the PUBLISH sets the initial Forward State (default 1).
	if f, ok := msg.Parameters.Find(message.ParamForward); ok && f.Byte == 0 {
		sub.SetForwardState(0)
	}

	// Register the upstream and reply REQUEST_OK atomically under the
	// stream's broker write lock: registration must precede the OK (a prompt
	// SUBSCRIBE elsewhere must find the track), and the OK must be the
	// stream's next message ahead of any propagated REQUEST_UPDATE.
	var entry *registry.TrackEntry
	if err := sub.Broker.WriteMessageAfterSetup(func() error {
		entry, _ = h.tracks.AddUpstream(fullName, sub, registry.WithProperties(msg.TrackProperties))
		// §9.20.17: PUBLISH may carry LARGEST_OBJECT.
		saveLargestLocation(entry, msg.Parameters)
		return nil
	}, &message.RequestOK{}); err != nil {
		h.log.LogAttrs(ctx, slog.LevelDebug, "PUBLISH REQUEST_OK write failed",
			slog.String("err", err.Error()))
		h.tracks.RemoveUpstream(fullName, sub.ID)
		h.sess.UnregisterInboundTrackAlias(msg.TrackAlias)
		release()
		h.tracks.ForgetStreams(h.sess, bound.Binding)
		return
	}
	defer func() {
		h.log.LogAttrs(ctx, slog.LevelDebug, "PUBLISH stream ended, removing upstream",
			slog.String("name", string(msg.Name)))
		// The publication is Terminated: the publisher may bind the alias anew
		// (§3.1.3), and until it does the hold routes the late streams.
		h.sess.UnregisterInboundTrackAlias(msg.TrackAlias)
		toldLate := h.tracks.RemoveUpstreamThen(fullName, sub.ID, func() {
			awaitLateStreams(h.tracks, sub, bound.Binding)
		})
		release()
		h.tracks.ForgetStreams(h.sess, bound.Binding)
		h.reofferTrack(entry, toldLate)
	}()
	h.log.LogAttrs(ctx, slog.LevelDebug, "PUBLISH accepted, waiting for publisher",
		slog.String("name", string(msg.Name)))

	// §7.6: resume a paused upstream if any downstream forwards. Spawned: the
	// response is read by the Serve loop serveUpstreamStream starts below.
	if sub.ForwardState() == 0 && anyDownstreamForwards(entry) {
		h.spawn(func() { h.propagateForwardUpstream(ctx, fullName) })
	} else if sub.ForwardState() == 1 && !anyDownstreamForwards(entry) {
		// Nobody watches it yet: paused unless somebody comes.
		h.pauseUnwatched(fullName)
	}

	h.forwardToTrackSubscribers(entry)

	// Block until the publisher tears the stream down, routing §9.5
	// responses to any upstream REQUEST_UPDATE the relay sends meanwhile
	// (e.g. NEW_GROUP_REQUEST propagation).
	h.serveUpstreamStream(ctx, sub)
}

// forwardToTrackSubscribers offers entry's track to every SUBSCRIBE_TRACKS
// holder whose prefix matches (§3.6, §9.18); see forwardTrack.
func (h *sessionHandler) forwardToTrackSubscribers(entry *registry.TrackEntry) {
	for _, sub := range h.names.MatchSubscribers(entry.FullName.Namespace) {
		if sub.WantsTracks && sub.ForwardTrack != nil {
			sub.ForwardTrack(sub, entry)
		}
	}
}

// reofferTrack offers entry's track again to the SUBSCRIBE_TRACKS holders
// whose subscription of it [registry.TrackRegistry.RemoveUpstreamThen] told
// late (§3.6): an upstream that came during the hold found it still running,
// and offered them none.
func (h *sessionHandler) reofferTrack(entry *registry.TrackEntry, toldLate []*registry.DownstreamSub) {
	if len(toldLate) == 0 || !hasEstablishedUpstream(entry) {
		return
	}
	for _, sub := range h.names.MatchSubscribers(entry.FullName.Namespace) {
		told := slices.ContainsFunc(toldLate, func(d *registry.DownstreamSub) bool { return d.Session == sub.Session })
		if told && sub.WantsTracks && sub.ForwardTrack != nil {
			sub.ForwardTrack(sub, entry)
		}
	}
}

// notEchoedInPublish are the SUBSCRIBE_TRACKS parameters
// [publishParamsForSubscriber] does not copy: AUTHORIZATION_TOKEN (§9.20.2), and
// the ones it sets itself.
var notEchoedInPublish = []message.ParamID{
	message.ParamAuthorizationToken, message.ParamForward, message.ParamGroupOrder, message.ParamLargestObject,
}

// publishParamsForSubscriber builds the Parameters of a PUBLISH forwarded for
// a SUBSCRIBE_TRACKS. None come from the upstream (§9.20.1: "not forwarded by
// Relays"):
//   - SUBSCRIBE_TRACKS parameters valid on PUBLISH are echoed (§3.6.2),
//     except AUTHORIZATION_TOKEN (§9.20.2);
//   - FORWARD=0 only when the subscriber set it;
//   - GROUP_ORDER always: the subscriber's, else the publisher's preference
//     (§9.20.8), which the subscription's fills follow; §3.6.2 has these
//     "explicitly communicated in the PUBLISH";
//   - LARGEST_OBJECT is the relay's own watermark (§9.20.17).
func publishParamsForSubscriber(tp *registry.TracksParams, entry *registry.TrackEntry) message.Parameters {
	var out message.Parameters
	for _, p := range tp.Params {
		if slices.Contains(notEchoedInPublish, p.Type) {
			continue
		}
		if (message.Parameters{p}).CheckScope(message.ScopePublish) == nil {
			out = append(out, p)
		}
	}
	if !tp.Forward {
		out = append(out, message.ForwardParam(false))
	}
	order := message.GroupOrder(tp.GroupOrder)
	if order == 0 {
		order = entry.DefaultGroupOrder()
	}
	out = append(out, message.GroupOrderParam(order))
	if largest, ok := entry.GetLargest(); ok {
		out = append(out, message.LargestObjectParam(largest.Group, largest.Object))
	}
	return out
}

// emitPublishSkipped queues a PUBLISH_SKIPPED (§9.19) for fullName on sub's
// SUBSCRIBE_TRACKS stream, the §3.6.3 response to an exhausted bidi-stream
// limit, and records it at the track's upstream epoch: the skip is "scoped to
// a single PUBLISH", so only a new upstream offers the track again, not a
// prefix update that moves away and back (see
// [registry.SubscriberEntry.NoteSkipped]).
func (h *sessionHandler) emitPublishSkipped(
	ctx context.Context,
	sub *registry.SubscriberEntry,
	fullName track.FullTrackName,
	epoch uint64,
) {
	if !h.names.PublishSkipped(sub, fullName.Namespace, fullName.Name) {
		return // a TRACK_NAMESPACE_PREFIX update moved the subscription away
	}
	sub.NoteSkipped(fullName.Key(), epoch)
	h.log.LogAttrs(ctx, slog.LevelDebug, "PUBLISH_SKIPPED queued",
		slog.String("name", string(fullName.Name)))
}
