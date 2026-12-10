package relay

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/track"
)

// trackStatusTimeout, when set by a test, replaces trackStatusUpstreamTimeout.
var trackStatusTimeout atomic.Int64

// trackStatusUpstreamTimeout bounds a forwarded TRACK_STATUS's upstream round
// trip, as FILL_TIMEOUT's default bounds a stitch FETCH's (§15.6): a
// candidate that does not answer within it counts as TIMEOUT.
const trackStatusUpstreamTimeout = defaultUpstreamFetchTimeout

// handleTrackStatus implements TRACK_STATUS (§9.13): a metadata-only query for
// a track's Properties and existence, which the relay "treats ... identically
// as if it had received a SUBSCRIBE", without creating a subscription. The
// reply is TRACK_STATUS_OK (a REQUEST_OK, [message.TrackStatusOK]) carrying
// what the relay's SUBSCRIBE_OK would: the Track Properties and §9.20.17
// LARGEST_OBJECT.
//
// A track with an Established subscription is answered from the track
// registry. Otherwise, as SUBSCRIBE would go upstream, TRACK_STATUS is
// forwarded to every candidate SUBSCRIBE would try (§9.13: relays "MAY
// forward TRACK_STATUS to one or more publishers"; see
// [sessionHandler.trackStatusUpstream]), and their answers are combined as a
// SUBSCRIBE_OK's would be: the entry's Track Properties if it has any, else
// the first answer's (§7.7), and the largest LARGEST_OBJECT of all, the
// entry's included (§9.20.17). If none answers OK, the refusal is the one
// SUBSCRIBE would give.
func (h *sessionHandler) handleTrackStatus(ctx context.Context, req *session.Request, msg *message.TrackStatus) {
	if err := h.auth.AuthorizeTrackStatus(ctx, h.sess, msg); err != nil {
		h.rejectAuth(ctx, req, "TrackStatus", err)
		return
	}

	fullName := track.FullTrackName{Namespace: msg.Namespace, Name: msg.Name}
	var (
		properties []byte
		largest    message.Location
		hasLargest bool
	)
	entry, known := h.tracks.Get(fullName.Key())
	if known {
		properties = entry.GetProperties()
		largest, hasLargest = entry.GetLargest()
	}
	if !known || !hasEstablishedUpstream(entry) {
		// §15.1: a forwarded TRACK_STATUS holds upstream requests open, so
		// it counts against the subscription cap while it does.
		if !h.limiter.acquireSub() {
			h.rejectExcessiveLoad(ctx, req, "subscription")
			return
		}
		oks, err := h.forwardTrackStatus(ctx, req, fullName)
		h.limiter.releaseSub()
		if len(oks) == 0 {
			h.rejectTrackStatus(ctx, req, err)
			return
		}
		properties, largest, hasLargest = mergeTrackStatus(oks, properties, largest, hasLargest)
	}

	reply := &message.TrackStatusOK{}
	// §9.20.21: INCLUDE_PROPERTIES=0 empties the Track Properties only.
	if includeProperties(msg.Parameters) {
		reply.TrackProperties = properties
	}
	// §9.20.17: LARGEST_OBJECT only once Objects have been published.
	if hasLargest {
		reply.Parameters = message.Parameters{message.LargestObjectParam(largest.Group, largest.Object)}
	}
	// AcceptTrackStatus FINs after the reply (§9.13).
	if err := req.AcceptTrackStatus(reply); err != nil {
		h.log.LogAttrs(ctx, slog.LevelDebug, "TRACK_STATUS_OK write failed",
			slog.String("err", err.Error()))
	}
}

// mergeTrackStatus combines TRACK_STATUS_OKs with what the relay already
// knows of the track, as a SUBSCRIBE_OK's would be: its Track Properties if
// any, else the first answer's (§7.7), and the largest LARGEST_OBJECT
// (§9.20.17).
func mergeTrackStatus(
	oks []*message.TrackStatusOK,
	properties []byte,
	largest message.Location,
	hasLargest bool,
) ([]byte, message.Location, bool) {
	for _, ok := range oks {
		if len(properties) == 0 {
			properties = ok.TrackProperties
		}
		p, found := ok.Parameters.Find(message.ParamLargestObject)
		if l := (message.Location{Group: p.Group, Object: p.Object}); found && (!hasLargest || largest.Less(l)) {
			largest, hasLargest = l, true
		}
	}
	return properties, largest, hasLargest
}

// rejectTrackStatus answers a TRACK_STATUS no candidate accepted: with the
// refusal SUBSCRIBE would give for err (see [upstreamRejection]), or
// DOES_NOT_EXIST when there was no candidate.
func (h *sessionHandler) rejectTrackStatus(ctx context.Context, req *session.Request, err error) {
	rej := &session.RequestRejectedError{Code: moqt.RequestDoesNotExist, Reason: "relay: track not known"}
	if err != nil {
		rej = upstreamRejection(err)
		rej.Reason = "relay: no upstream for track: " + err.Error()
	}
	if werr := req.Reject(rej); werr != nil && !errors.Is(werr, context.Canceled) {
		h.log.LogAttrs(ctx, slog.LevelDebug, "TRACK_STATUS reject write failed",
			slog.String("err", werr.Error()))
	}
}

// testHookTrackStatusJoined, when set by a test, runs once a request has
// joined, or started, the forwarded TRACK_STATUS round for its track.
var testHookTrackStatusJoined atomic.Pointer[func(track.FullTrackName)]

// trackStatusRounds is a relay's forwarded TRACK_STATUS rounds in flight, by
// track; see [sessionHandler.forwardTrackStatus]. Its ctx ends when the relay
// stops.
type trackStatusRounds struct {
	ctx context.Context
	end context.CancelFunc

	mu     sync.Mutex
	rounds map[roundKey]*trackStatusRound
}

// roundKey names a round: its track, and whether it asks this relay's own
// publishers only, as a peer relay's request does ([Config.PeerRelay]). A
// client's request does not join such a round, which leaves relays out.
type roundKey struct {
	track track.Key
	local bool
}

// trackStatusRound is one round's result, set before done closes.
type trackStatusRound struct {
	done chan struct{}
	oks  []*message.TrackStatusOK
	err  error
}

func newTrackStatusRounds() *trackStatusRounds {
	ctx, end := context.WithCancel(context.Background())
	return &trackStatusRounds{ctx: ctx, end: end, rounds: make(map[roundKey]*trackStatusRound)}
}

// forwardTrackStatus answers TRACK_STATUS for fullName from a round of
// [sessionHandler.trackStatusUpstream], shared with the other requests for the
// track that arrive while it is in flight (relay policy, so N requests do not
// make N upstream ones). The round runs on a relay-scoped goroutine, bounded
// by its timeout and by the relay stopping, not by any one requester, who
// stops waiting on its own STOP_SENDING.
//
// A request from a session the relay is asking about the track right now may
// be the relay's own TRACK_STATUS routed back to it on that session (§4.1),
// which the round waits on: it runs a round of its own instead, where the loop
// guard skips that session. A loop through other sessions (relay A's request
// reaching it back over a different session) is not detected; such a round
// waits out its timeout.
func (h *sessionHandler) forwardTrackStatus(
	ctx context.Context,
	req *session.Request,
	fullName track.FullTrackName,
) ([]*message.TrackStatusOK, error) {
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(req.Stream.Context(), cancel)()
	key := fullName.Key()
	if h.tracks.RequestPending(message.TypeTrackStatus, h.sess, key) {
		return h.trackStatusUpstream(waitCtx, fullName)
	}

	rs := h.statusRounds
	rk := roundKey{track: key, local: h.peerRelay}
	rs.mu.Lock()
	round := rs.rounds[rk]
	if round == nil {
		round = &trackStatusRound{done: make(chan struct{})}
		rs.rounds[rk] = round
		// Started from this tracked handler, so Stop joins it.
		h.relayGo(func() {
			round.oks, round.err = h.trackStatusUpstream(rs.ctx, fullName)
			rs.mu.Lock()
			delete(rs.rounds, rk)
			rs.mu.Unlock()
			close(round.done)
		})
	}
	rs.mu.Unlock()
	if hook := testHookTrackStatusJoined.Load(); hook != nil {
		(*hook)(fullName)
	}
	select {
	case <-round.done:
		return round.oks, round.err
	case <-waitCtx.Done():
		return nil, waitCtx.Err()
	}
}

// trackStatusUpstream forwards TRACK_STATUS for fullName, concurrently, to
// every candidate SUBSCRIBE would try (see [sessionHandler.subscribeUpstream]):
// each local publisher of a covering namespace and, unless the requester is a
// peer relay, each relay Discovery resolves. It returns their TRACK_STATUS_OKs in that order and, when there
// are none, the refusal SUBSCRIBE would give ([preferCandidateErr]), nil when there
// was no candidate.
//
// trackStatusUpstreamTimeout bounds the whole round, resolving the Discovery
// candidates included. A draining candidate is sent nothing
// (§9.2). Relay policy, as for SUBSCRIBE and FETCH: the requester's own
// session is skipped while a TRACK_STATUS for the track to it is in flight,
// since this request may be that one routed back, and a second would loop
// (§4.1).
func (h *sessionHandler) trackStatusUpstream(
	ctx context.Context,
	fullName track.FullTrackName,
) ([]*message.TrackStatusOK, error) {
	timeout := trackStatusUpstreamTimeout
	if d := time.Duration(trackStatusTimeout.Load()); d > 0 {
		timeout = d
	}
	upCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	key := fullName.Key()
	var lastErr error
	fail := func(err error) {
		lastErr = preferCandidateErr(lastErr, err)
	}
	var candidates []*session.Session
	seen := map[*session.Session]bool{}
	add := func(sess *session.Session) {
		if seen[sess] {
			return
		}
		seen[sess] = true
		switch {
		case goingAway(sess):
			fail(errGoingAway)
		case sess == h.sess && h.tracks.RequestPending(message.TypeTrackStatus, sess, key):
		default:
			candidates = append(candidates, sess)
		}
	}
	for _, pub := range h.names.MatchPublishers(fullName.Namespace) {
		add(pub.Session)
	}
	var (
		remotes  []*session.Session
		draining bool
	)
	if !h.peerRelay {
		remotes, draining = h.upstreams.resolveUpstreams(upCtx, fullName.Namespace)
	}
	if draining {
		fail(errGoingAway)
	}
	for _, remote := range remotes {
		add(remote)
	}

	oks := make([]*message.TrackStatusOK, len(candidates))
	errs := make([]error, len(candidates))
	var wg sync.WaitGroup
	for i, sess := range candidates {
		done := h.tracks.BeginRequest(message.TypeTrackStatus, sess, key)
		wg.Go(func() {
			defer done()
			ts, err := sess.TrackStatus(upCtx, &message.TrackStatus{Namespace: fullName.Namespace, Name: fullName.Name})
			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					err = &session.RequestRejectedError{
						Code:   moqt.RequestTimeout,
						Reason: "relay: TRACK_STATUS timed out",
					}
				}
				errs[i] = err
				return
			}
			_ = ts.Close()
			oks[i] = ts.OK
		})
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			fail(err)
		}
	}
	return slices.DeleteFunc(oks, func(ok *message.TrackStatusOK) bool { return ok == nil }), lastErr
}
