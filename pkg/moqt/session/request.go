package session

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
)

// ErrRequestIDParityViolation is returned by [Session.CheckPeerRequestID] when
// the peer sends a Request ID whose parity does not match the expected value
// per §6.4.2.1. [Session.AcceptRequest] has already closed the session with
// INVALID_REQUEST_ID; another caller of CheckPeerRequestID MUST.
type ErrRequestIDParityViolation struct {
	RequestID    uint64
	ExpectedEven bool // true = expected even (peer is client), false = expected odd (peer is server)
}

func (e *ErrRequestIDParityViolation) Error() string {
	want := "even"
	if !e.ExpectedEven {
		want = "odd"
	}
	return fmt.Sprintf(
		"moqt/session: peer Request ID %d has wrong parity (want %s) — INVALID_REQUEST_ID",
		e.RequestID,
		want,
	)
}

// ErrDuplicateRequestID is returned by [Session.CheckPeerRequestID] (and thus
// AcceptRequest) when the peer reuses a Request ID (§6.4.2.1: "a duplicate
// Request ID" MUST close the session with INVALID_REQUEST_ID). Cross-stream
// delivery reordering is tolerated — an ID below the high-water mark counts
// as a duplicate only once every unseen ID it could have been is accounted
// for. [Session.AcceptRequest] has already closed the session with
// INVALID_REQUEST_ID; another caller of CheckPeerRequestID MUST.
type ErrDuplicateRequestID struct {
	RequestID uint64
	MaxSeen   uint64
}

func (e *ErrDuplicateRequestID) Error() string {
	return fmt.Sprintf(
		"moqt/session: peer Request ID %d already consumed (high-water mark %d) — INVALID_REQUEST_ID",
		e.RequestID,
		e.MaxSeen,
	)
}

// ErrUnexpectedRequestUpdate is returned by AcceptRequest when a peer opens a
// request stream with REQUEST_UPDATE, which §9.5 allows only as a follow-up.
// AcceptRequest has already closed the session with PROTOCOL_VIOLATION.
type ErrUnexpectedRequestUpdate struct {
	RequestID uint64
}

// ErrUnexpectedPublishStateNotify is returned by AcceptRequest when a peer
// opens a request stream with PUBLISH_STATE_NOTIFY, which §9.10 allows only on
// an existing subscription's stream. AcceptRequest has already closed the
// session with PROTOCOL_VIOLATION.
var ErrUnexpectedPublishStateNotify = errors.New(
	"moqt/session: PUBLISH_STATE_NOTIFY as the first message of a request stream — PROTOCOL_VIOLATION")

func (e *ErrUnexpectedRequestUpdate) Error() string {
	return fmt.Sprintf(
		"moqt/session: REQUEST_UPDATE (Request ID %d) as the first message of a request stream — PROTOCOL_VIOLATION",
		e.RequestID,
	)
}

// ErrUnexpectedRequestOpener is returned by AcceptRequest when a peer opens a
// request stream with a message that is not a request opener (§6.3), including
// an unknown type. AcceptRequest has already closed the session with
// PROTOCOL_VIOLATION.
type ErrUnexpectedRequestOpener struct {
	Type message.Type
}

func (e *ErrUnexpectedRequestOpener) Error() string {
	return fmt.Sprintf(
		"moqt/session: %s as the first message of a request stream — PROTOCOL_VIOLATION", e.Type)
}

// isRequestOpener reports whether msg is one of the seven messages that may
// open a request stream (§6.3; marked "First" in Table 5).
func isRequestOpener(msg message.Message) bool {
	switch msg.(type) {
	case *message.Subscribe, *message.Publish, *message.Fetch, *message.TrackStatus,
		*message.PublishNamespace, *message.SubscribeNamespace, *message.SubscribeTracks:
		return true
	}
	return false
}

// ErrTooManyRequestUpdates is returned by [RequestUpdateLimiter.Received] when
// a peer exceeds the per-request-stream MAX_REQUEST_UPDATES limit it was
// advertised (§9.1.7). The caller MUST close the session with
// SessionTooManyRequestUpdates.
type ErrTooManyRequestUpdates struct {
	Limit uint64
}

func (e *ErrTooManyRequestUpdates) Error() string {
	return fmt.Sprintf(
		"moqt/session: peer exceeded MAX_REQUEST_UPDATES (%d) outstanding on a request stream — TOO_MANY_REQUEST_UPDATES",
		e.Limit,
	)
}

// RequestUpdateLimiter enforces the receive-side MAX_REQUEST_UPDATES limit
// (§9.1.7) for a single request stream. A REQUEST_UPDATE is "outstanding"
// from when it is received until this endpoint writes the mandated
// REQUEST_OK/REQUEST_ERROR; the sender may not have more than the advertised
// limit outstanding at once. Construct one per stream via
// [Session.NewRequestUpdateLimiter].
//
// A limiter is not safe for concurrent use, which matches the single-reader
// invariant of the follow-up loops ([RequestBroker.Serve] and the relay's
// per-stream readers). A limit of 0 (the default, meaning the option was not
// advertised) disables the check.
type RequestUpdateLimiter struct {
	limit       uint64
	outstanding uint64
}

// NewRequestUpdateLimiter returns a limiter seeded with the MAX_REQUEST_UPDATES
// value this session advertised to the peer.
func (s *Session) NewRequestUpdateLimiter() *RequestUpdateLimiter {
	return &RequestUpdateLimiter{limit: s.maxRequestUpdates}
}

// Received records an inbound REQUEST_UPDATE. It returns
// [*ErrTooManyRequestUpdates] when the stream already holds the advertised
// limit of outstanding updates (§9.1.7: the endpoint MUST then close the
// session with TOO_MANY_REQUEST_UPDATES); the caller owns that close, mirroring
// [Session.CheckPeerRequestID]. On success the update counts as outstanding
// until a matching [RequestUpdateLimiter.Responded].
func (l *RequestUpdateLimiter) Received() error {
	if l.limit != 0 && l.outstanding >= l.limit {
		return &ErrTooManyRequestUpdates{Limit: l.limit}
	}
	l.outstanding++
	return nil
}

// Responded releases the credit a successful [RequestUpdateLimiter.Received]
// took, once this endpoint has written the mandated REQUEST_OK/REQUEST_ERROR.
// Callers pair it with exactly one Received that returned nil (a Received that
// errored closes the session and never reaches here), so outstanding is always
// at least 1 on entry.
func (l *RequestUpdateLimiter) Responded() {
	l.outstanding--
}

// RequestRejectedError is returned by a request opener when the peer answers
// with REQUEST_ERROR (§9.4).
type RequestRejectedError struct {
	Code   moqt.RequestErrorCode
	Reason string
	// RetryInterval is the raw Retry Interval (§9.4.2); see
	// [RequestRejectedError.RetryAfter].
	RetryInterval uint64
	// Redirect is where to retry the request (§9.4.1), present exactly when
	// Code is REDIRECT: an empty ConnectURI means this session's URI.
	Redirect *message.Redirect
}

// rejection converts a REQUEST_ERROR answering a message of type req into a
// *RequestRejectedError; for a REQUEST_UPDATE the request it updates is not
// known, so only the Connect URI is checked. A Redirect that §9.4.1 makes
// session-fatal closes the session with PROTOCOL_VIOLATION, and that error is
// returned instead.
func (s *Session) rejection(m *message.RequestError, req message.Type) error {
	if err := redirectViolation(m.Redirect, req, s.role == roleServer); err != nil {
		return s.closeProtocolViolation(fmt.Errorf("moqt/session: received %w", err))
	}
	return &RequestRejectedError{
		Code:          m.ErrorCode,
		Reason:        m.ErrorReason,
		RetryInterval: m.RetryInterval,
		Redirect:      m.Redirect,
	}
}

// redirectViolation reports a Redirect for a request of type req that the
// receiver, a server when atServer, MUST close the session for (§9.4.1): "If
// a server receives a Redirect with a non-zero Connect URI Length", or a
// non-empty Track Name "in a Redirect for a namespace-scoped request".
func redirectViolation(rd *message.Redirect, req message.Type, atServer bool) error {
	switch {
	case rd == nil:
		return nil
	case atServer && len(rd.ConnectURI) > 0:
		return errors.New("a Redirect with a Connect URI at a server (§9.4.1)")
	case len(rd.TrackName) > 0 &&
		(req == message.TypeSubscribeNamespace || req == message.TypePublishNamespace ||
			req == message.TypeSubscribeTracks):
		return fmt.Errorf("a Redirect with a Track Name for %s (§9.4.1)", req)
	}
	return nil
}

// RetryAfter decodes RetryInterval (§9.4.2): whether the request may be
// retried with the same parameters, and the minimum wait before doing so.
func (e *RequestRejectedError) RetryAfter() (time.Duration, bool) {
	if e.RetryInterval == 0 {
		return 0, false
	}
	ms := e.RetryInterval - 1
	if ms > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return time.Duration(math.MaxInt64), true // a varint can exceed Duration
	}
	return time.Duration(ms) * time.Millisecond, true
}

func (e *RequestRejectedError) Error() string {
	return fmt.Sprintf("moqt request rejected: %s (code %#x)", e.Reason, uint64(e.Code))
}

// Request is an inbound MoQT request stream (§6.3, §6.4.2.1) after its first
// message has been parsed.
//
// "Request" here matches MoQT's terminology, not the one-shot RPC sense the
// word usually implies in Go. A request is a long-lived request-response
// interaction identified by a Request ID: the bidi stream stays open for the
// lifetime of the operation, the responder writes an initial response
// (REQUEST_OK / REQUEST_ERROR / SUBSCRIBE_OK / PUBLISH_OK), and either side
// may send follow-up messages on the same stream — REQUEST_UPDATE from the
// requester, PUBLISH_DONE from a publisher, additional REQUEST_OKs in
// response to updates, and so on — until one side FINs or resets the stream.
//
// Handlers read First to decide what to do, write responses via Reply or
// RejectError, and use Stream directly for any further messages or to close
// the send side.
type Request struct {
	Stream Stream
	First  message.Message

	// Tokens holds the AUTHORIZATION_TOKEN values (§9.20.2) carried by
	// First, fully resolved against the inbound token cache: REGISTER and
	// USE_VALUE tokens contribute their (Type, Value) directly, USE_ALIAS
	// tokens are resolved to the previously-registered value, and DELETE
	// tokens are applied to the cache without producing an entry here. It is
	// nil when the request carried no tokens. Handlers (and
	// [Session.VerifyRequestTokens]) consult it to authorize the request;
	// callers never see a bare alias.
	Tokens []ResolvedToken

	// s is the owning session, used by the AcceptSubscribe / AcceptPublish
	// helpers to allocate Track Aliases and register inbound aliases.
	s *Session

	// okSent records that Reply has sent a REQUEST_OK, so a later one answers
	// a REQUEST_UPDATE (§9.3).
	okSent atomic.Bool
}

// AcceptRequest blocks until a peer opens a bidirectional stream, reads and
// parses the first message, and returns the result. The session must be past
// SETUP (i.e. Open has returned successfully).
//
// Requests that target a reserved namespace the MOQT implementation owns
// (§2.4.3 "." and §6.5 ".session") are answered with REQUEST_ERROR
// DOES_NOT_EXIST and skipped transparently — the caller (and, for a relay, any
// other session) never observes them, satisfying "Relays MUST NOT forward
// requests for session-level tracks and namespaces". AcceptRequest loops until
// it has an application-visible request to return.
//
// A stream not opened by a request message (§6.3), whose first message is
// malformed (§9, wrapping [message.ErrMalformedMessage]), or a PUBLISH with a
// session-fatal Track Property value (§10.5, §10.6), closes the session with
// PROTOCOL_VIOLATION; the error is *ErrUnexpectedRequestOpener,
// *ErrUnexpectedRequestUpdate, ErrUnexpectedPublishStateNotify or the parse
// error. A Request ID violation (§6.4.2.1) closes it with INVALID_REQUEST_ID and
// returns *ErrRequestIDParityViolation or *ErrDuplicateRequestID, and a token
// cache fault (§8.9) with the *TokenCacheError's Code. A stream that ends
// or is reset before its first message is complete fails only that request
// (§6.4.2.2, §6.4.2.3): it is reset and AcceptRequest moves on.
func (s *Session) AcceptRequest(ctx context.Context) (*Request, error) {
	for {
		stream, err := s.conn.AcceptStream(ctx)
		if err != nil {
			return nil, err
		}
		// readResponse bridges ctx to the otherwise context-free Parse, so a
		// peer that opens the stream but stalls mid-message cannot wedge the
		// accept loop past cancellation.
		msg, err := s.readResponse(ctx, stream)
		if err != nil {
			if ctx.Err() != nil {
				resetStream(stream)
				return nil, ctx.Err()
			}
			// §6.3: readResponse already closed the session; this only shapes
			// the error.
			if typ, ok := errors.AsType[message.ErrUnknownType](err); ok {
				resetStream(stream)
				return nil, s.closeProtocolViolation(&ErrUnexpectedRequestOpener{Type: message.Type(typ)})
			}
			if errors.Is(err, message.ErrMalformedMessage) {
				resetStream(stream)
				return nil, fmt.Errorf("moqt/session: parse request first message: %w", err)
			}
			// §6.4.2.2, §6.4.2.3: the peer ended or reset the stream first, which
			// fails that request only. A closed session fails AcceptStream.
			cancelRequest(stream)
			continue
		}

		// §9.5, §6.3: REQUEST_UPDATE never opens a stream.
		if upd, ok := msg.(*message.RequestUpdate); ok {
			resetStream(stream)
			return nil, s.closeProtocolViolation(&ErrUnexpectedRequestUpdate{RequestID: upd.RequestID})
		}

		// §9.10: PUBLISH_STATE_NOTIFY never opens a stream. It carries no
		// Request ID, so the §6.4.2.1 check below would not catch it.
		if _, ok := msg.(*message.PublishStateNotify); ok {
			resetStream(stream)
			return nil, s.closeProtocolViolation(ErrUnexpectedPublishStateNotify)
		}

		// §6.3: "Bidirectional streams MUST NOT begin with any other message
		// type unless negotiated."
		if !isRequestOpener(msg) {
			resetStream(stream)
			return nil, s.closeProtocolViolation(&ErrUnexpectedRequestOpener{Type: msg.Type()})
		}

		// §9.20.1 / §9.20: a parameter outside the opener's scope, or a
		// repeated one, closes the session.
		if err := s.CheckPeerParams(message.ScopeOfRequest(msg.Type()), msg); err != nil {
			resetStream(stream)
			return nil, err
		}
		// §10.5, §10.6: on receipt, whatever the application answers.
		if pub, ok := msg.(*message.Publish); ok {
			if err := s.checkTrackPropertyValues(pub.TrackProperties, "PUBLISH"); err != nil {
				resetStream(stream)
				return nil, err
			}
		}

		// §6.4.2.1 parity and duplicate check.
		if m, ok := msg.(message.WithRequestID); ok {
			if err := s.CheckPeerRequestID(m.GetRequestID()); err != nil {
				resetStream(stream)
				_ = s.Close(moqt.SessionInvalidRequestID, err.Error())
				return nil, err
			}
		}

		// §8.9: REGISTER tokens commit before any rejection, so the alias
		// persists even if the request fails. A *TokenCacheError is
		// session-fatal.
		tokens, err := s.processRequestTokens(msg)
		if err != nil {
			resetStream(stream)
			if tce, ok := errors.AsType[*TokenCacheError](err); ok {
				_ = s.Close(tce.Code, tce.Error())
			}
			return nil, err
		}

		// §2.4.3 / §6.5: reserved namespaces the implementation owns are
		// rejected here, after token processing; other "."-prefixed ones reach
		// the application.
		if reason, reject := reservedNamespaceRejection(msg); reject {
			rejectStreamWithError(stream, moqt.RequestDoesNotExist, reason)
			continue
		}

		return &Request{Stream: stream, First: msg, Tokens: tokens, s: s}, nil
	}
}

// maxTrackedRequestIDGaps bounds [Session.CheckPeerRequestID]'s memory for
// below-the-mark Request IDs that may still legitimately arrive late. A
// conforming peer creates gaps only through delivery reordering of in-flight
// requests (it allocates in +2 increments), so the bound is far above any
// realistic reorder window; when it overflows, the lowest (oldest) gaps are
// evicted first — they are the least plausible late arrivals — and a later
// arrival for an evicted one reads as a duplicate.
const maxTrackedRequestIDGaps = 1024

// evictLowestGapsLocked removes the n smallest Request IDs from gaps, keeping
// the newest entries claimable when the cap forces a choice. O(cap log cap),
// and only runs on a jump that overflows the cap. Caller holds s.mu.
func evictLowestGapsLocked(gaps map[uint64]struct{}, n int) {
	ids := make([]uint64, 0, len(gaps))
	for id := range gaps {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids[:min(n, len(ids))] {
		delete(gaps, id)
	}
}

// CheckPeerRequestID validates one inbound Request ID per §6.4.2.1 and records
// it. It applies to every peer message that consumes a Request ID — the
// first message of a request stream (AcceptRequest calls this) and follow-up
// REQUEST_UPDATEs ([RequestBroker.Serve] and relay follow-up readers call it
// for those).
//
// Two violations are session-fatal per §6.4.2.1, and the caller MUST close the
// session with [moqt.SessionInvalidRequestID] (AcceptRequest does so itself):
//
//   - wrong parity for the sender (*ErrRequestIDParityViolation);
//   - a duplicate ID (*ErrDuplicateRequestID).
//
// An ID below the high-water mark is NOT automatically a duplicate: the peer
// allocates in +2 increments, but requests ride separate QUIC streams and
// can be delivered out of order, so each unseen ID below the mark stays
// claimable exactly once.
func (s *Session) CheckPeerRequestID(rid uint64) error {
	// §6.4.2.1: the client generates even Request IDs (starting at 0), the
	// server odd ones (starting at 1); peerMustBeEven is true when we are
	// the server.
	peerMustBeEven := s.role == roleServer
	if peerMustBeEven && rid%2 != 0 {
		return &ErrRequestIDParityViolation{RequestID: rid, ExpectedEven: true}
	}
	if !peerMustBeEven && rid%2 != 1 {
		return &ErrRequestIDParityViolation{RequestID: rid, ExpectedEven: false}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.peerRequestIDSeen || rid > s.peerRequestIDMax {
		s.recordRequestIDGapsLocked(rid, peerMustBeEven)
		s.peerRequestIDSeen = true
		s.peerRequestIDMax = rid
		return nil
	}
	if _, open := s.peerRequestIDGaps[rid]; open {
		delete(s.peerRequestIDGaps, rid)
		return nil
	}
	return &ErrDuplicateRequestID{RequestID: rid, MaxSeen: s.peerRequestIDMax}
}

// recordRequestIDGapsLocked records the peer Request IDs an advance of the
// high-water mark to rid skips over, as claimable reorder gaps. The peer's
// sequence starts at its parity base (§6.4.2.1: client 0, server 1), so on the
// very first observation everything below rid is potentially in flight. All
// new gaps are newer than every existing entry (which lie below the previous
// mark), so keeping the newest cap-many claimable means inserting at most
// cap new gaps (newest first) and evicting the lowest old entries to make
// room. Caller holds s.mu.
func (s *Session) recordRequestIDGapsLocked(rid uint64, peerMustBeEven bool) {
	lo := uint64(0)
	if !peerMustBeEven {
		lo = 1
	}
	if s.peerRequestIDSeen {
		lo = s.peerRequestIDMax + 2
	}
	if rid <= lo {
		return
	}
	newGaps := maxTrackedRequestIDGaps
	if d := (rid - lo) / 2; d < maxTrackedRequestIDGaps {
		newGaps = int(d)
	}
	if excess := len(s.peerRequestIDGaps) + newGaps - maxTrackedRequestIDGaps; excess > 0 {
		evictLowestGapsLocked(s.peerRequestIDGaps, excess)
	}
	if s.peerRequestIDGaps == nil {
		s.peerRequestIDGaps = make(map[uint64]struct{})
	}
	for id, n := rid, 0; n < newGaps; n++ {
		id -= 2
		s.peerRequestIDGaps[id] = struct{}{}
	}
}

// resetStream cancels both directions of a bidi request stream (§6.4.2.3) with
// StreamResetInternalError (§12.5) — the common teardown when a request stream
// is abandoned mid-parse or fails §6.4.2.1 validation.
func resetStream(s Stream) {
	s.CancelRead(uint64(moqt.StreamResetInternalError))
	s.CancelWrite(uint64(moqt.StreamResetInternalError))
}

// rejectStreamWithError applies [Request.RejectError]'s teardown on the
// pre-Request path in AcceptRequest, where no *Request value exists yet. Its
// error is dropped because there is nothing left to do with it: RejectError
// has already reset the stream if the REQUEST_ERROR could not be sent.
func rejectStreamWithError(stream Stream, code moqt.RequestErrorCode, reason string) {
	_ = (&Request{Stream: stream}).RejectError(code, reason)
}

// requestHandle is the state every typed request handle embeds: the open
// request stream, the owning session and the request's §6.4.2.1 Request ID. It
// provides the shared Close, Update and Broker methods.
type requestHandle struct {
	// Stream is the request stream. [requestHandle.Close] cancels the
	// request; Stream.Close only FINs this side (§6.4.2.2).
	Stream

	s         *Session
	requestID uint64

	brokerOnce sync.Once
	broker     atomic.Pointer[RequestBroker]

	// finished records that writeThenClose sent this side's final message
	// and FIN, so Close must not reset it.
	finished atomic.Bool

	// Follow-ups the peer may send (§9.5 / §9.10) and the §9.20.1 scope of
	// its REQUEST_UPDATEs; applied to the broker on creation.
	peerUpdate, peerNotify bool
	updateScope            message.ParamScope

	// inboundAlias is the inbound Track Alias this request registered
	// (§3.1.3), when holdsAlias: the receiving side of a subscription. It is
	// released once the subscription is Terminated (§3.1); see terminated.
	inboundAlias uint64
	holdsAlias   bool
	released     atomic.Bool
	// peerDone records that the publisher's FIN was read.
	peerDone atomic.Bool

	// namespaces marks a SUBSCRIBE_NAMESPACE, whose broker checks each
	// NAMESPACE_DONE against the NAMESPACEs before it (§4.2); nsPrefix is
	// the Track Namespace Prefix it was sent with.
	namespaces bool
	nsPrefix   wire.TrackNamespace

	// goaways checks the GOAWAYs this stream carries (§9.2), for every
	// reader of the handle.
	goaways RequestGoaways

	// answered is TypeSubscribe or TypePublish for a request this side sent,
	// whose response was read: its broker closes the session on another
	// (§3.1). Zero otherwise.
	answered message.Type
}

// Read reads the request stream. On the receiving side of a subscription
// ([Subscription], [IncomingPublication]) the publisher's FIN ends it — "by
// sending PUBLISH_DONE and closing the stream" (§3.1) — which releases the
// Track Alias (§3.1.3).
func (h *requestHandle) Read(p []byte) (int, error) {
	n, err := h.Stream.Read(p)
	if errors.Is(err, io.EOF) {
		h.peerFinished()
	}
	return n, err
}

// peerFinished records the publisher's FIN on the receiving side of a
// subscription, which Terminates it (§3.1).
func (h *requestHandle) peerFinished() {
	if h.holdsAlias {
		h.peerDone.Store(true)
		h.terminated()
	}
}

// terminated releases the inbound Track Alias the first time the subscription
// is Terminated: a handle can see that more than once (Close after the FIN),
// and a second release would take a registration another subscription
// sharing the alias holds (§3.1).
func (h *requestHandle) terminated() {
	if h.holdsAlias && h.released.CompareAndSwap(false, true) {
		h.s.UnregisterInboundTrackAlias(h.inboundAlias)
	}
}

// Close cancels the request by resetting both stream directions (§6.4.2.3). If
// this side already sent its final message and FIN (e.g. [Publication.Done]),
// only reading is stopped, so that message is not lost. A subscription is then
// Terminated (§3.1), so its Track Alias is released.
//
// Once a subscription's publisher has completed it (its FIN was read through
// the handle or its broker), Close FINs instead, as §6.4.2.2 asks once nothing
// further will be sent. Otherwise Close cannot know whether the peer completed the
// request; after that, use Stream.Close to FIN.
func (h *requestHandle) Close() error {
	h.terminated()
	if h.peerDone.Load() {
		return h.Stream.Close()
	}
	if h.finished.Load() {
		h.Stream.CancelRead(uint64(moqt.StreamResetCancelled))
		return nil
	}
	cancelRequest(h.Stream)
	return nil
}

// cancelRequest cancels a request stream in both directions (§6.4.2.3).
func cancelRequest(s Stream) {
	s.CancelRead(uint64(moqt.StreamResetCancelled))
	s.CancelWrite(uint64(moqt.StreamResetCancelled))
}

// Broker returns this request's [RequestBroker], creating it on first call.
// Run [RequestBroker.Serve] to own the stream's reads when follow-up traffic
// must coexist with updates. Once created, the handle's Update and terminal
// writes like [Publication.Done] go through the broker.
func (h *requestHandle) Broker() *RequestBroker {
	h.brokerOnce.Do(func() {
		b := h.s.NewRequestBroker(h.Stream)
		b.PeerMessages(h.peerUpdate, h.peerNotify)
		b.UpdateScope(h.updateScope)
		b.handle = h
		b.nsPrefix = h.nsPrefix
		h.broker.Store(b)
	})
	return h.broker.Load()
}

// Update sends a REQUEST_UPDATE (§9.5) and awaits its REQUEST_OK or
// REQUEST_ERROR. params carries only the fields to change.
//
// Without a [requestHandle.Broker] this is [Session.UpdateRequest] and must be
// the stream's only reader; with one it delegates to [RequestBroker.Update].
func (h *requestHandle) Update(ctx context.Context, params message.Parameters) (*message.RequestOK, error) {
	if b := h.broker.Load(); b != nil {
		return b.Update(ctx, params)
	}
	return h.s.UpdateRequest(ctx, h, params) // h, so Read sees a FIN
}

// writeThenClose writes msg and FINs the send side, through the broker's
// write lock when one exists.
func (h *requestHandle) writeThenClose(msg message.Message) error {
	if b := h.broker.Load(); b != nil {
		if err := b.writeThenClose(msg); err != nil {
			return err
		}
		h.finished.Store(true)
		return nil
	}
	if err := message.Marshal(h.Stream, msg); err != nil {
		return err
	}
	if err := h.Stream.Close(); err != nil {
		return err
	}
	h.finished.Store(true)
	return nil
}

// openRequest opens a bidi stream and writes first as its initial message. On
// a write error the stream is reset.
func (s *Session) openRequest(first message.Message) (Stream, error) {
	stream, err := s.conn.OpenStream()
	if err != nil {
		return nil, err
	}
	return writeFirst(stream, first)
}

// openAllocRequest opens a request stream and writes m as its first message.
// m's Request ID (§6.4.2.1) is allocated only after the open succeeds, so a
// failed open consumes no ID. It does not await the response.
func (s *Session) openAllocRequest(m message.WithRequestID) (Stream, error) {
	stream, err := s.conn.OpenStream()
	if err != nil {
		return nil, err
	}
	m.SetRequestID(s.AllocRequestID())
	return writeFirst(stream, m)
}

// writeFirst marshals first as the initial message of a freshly opened request
// stream. On a write failure the stream is reset and the error is returned.
func writeFirst(stream Stream, first message.Message) (Stream, error) {
	if err := message.Marshal(stream, first); err != nil {
		resetStream(stream)
		return nil, fmt.Errorf("moqt/session: write request first message: %w", err)
	}
	return stream, nil
}

// readResponse parses one message from stream, honoring ctx by resetting the
// read side with StreamResetCancelled when ctx is done; it then returns
// ctx.Err(). A malformed message closes the session with PROTOCOL_VIOLATION.
//
// A cancellation landing between a successful Parse and stop() still resets
// the read side, and the message is returned: a call whose ctx ends just as
// its response is read succeeds, on a stream that reads nothing after it.
func (s *Session) readResponse(ctx context.Context, stream Stream) (message.Message, error) {
	stop := context.AfterFunc(ctx, func() {
		stream.CancelRead(uint64(moqt.StreamResetCancelled))
	})
	defer stop()
	msg, err := message.Parse(stream)
	if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	// §9, §9.20: unknown type, bad Length or unknown parameter.
	if errors.Is(err, message.ErrMalformedMessage) {
		return nil, s.closeProtocolViolation(err)
	}
	return msg, err
}

// awaitRequestResponse opens a request stream for m and awaits the initial
// response. A ctx done before the call fails it with ctx.Err(): m is not sent
// and takes no Request ID. An OK is handed to onOK, which then owns the
// stream; REQUEST_ERROR (§12.3) becomes a *RequestRejectedError; anything else
// is an error, and for SUBSCRIBE_NAMESPACE and SUBSCRIBE_TRACKS also closes
// the session (§4.2, §3.6). On either failure the stream is closed. One GOAWAY
// ahead of the response is checked, the response still awaited, and the
// GOAWAY put back as the stream's first follow-up (§9.2), bar where the
// response must come first.
func awaitRequestResponse[OK message.Message, R any](
	ctx context.Context,
	s *Session,
	m message.WithRequestID,
	onOK func(stream Stream, ok OK) (R, error),
) (R, error) {
	var zero R
	if err := ctx.Err(); err != nil {
		return zero, fmt.Errorf("moqt/session: %s not sent: %w", m.Type(), err)
	}
	stream, err := s.openAllocRequest(m)
	if err != nil {
		return zero, err
	}
	resp, err := s.readResponse(ctx, stream)
	// §9.2: "A GOAWAY MAY also be sent on a request stream to initiate
	// migration of that individual request", before its response too, save
	// where the response MUST be "the first message" (§4.2, §4.1). It is
	// checked as any on the stream is, and left for the stream's next reader,
	// as one after the response is; the request is still answered.
	if g, isGoaway := resp.(*message.Goaway); isGoaway && err == nil && !responseFirst(m.Type()) {
		var goaways RequestGoaways
		if gerr := goaways.Received(s, g); gerr != nil {
			return zero, gerr
		}
		resp, err = s.readResponse(ctx, stream)
		if g2, again := resp.(*message.Goaway); again && err == nil {
			return zero, goaways.Received(s, g2) // a second GOAWAY (§9.2)
		}
		stream = replayMessage(stream, g)
	}
	if err != nil {
		_ = stream.Close()
		return zero, fmt.Errorf("moqt/session: read %s response: %w", m.Type(), err)
	}
	if ok, isOK := resp.(OK); isOK {
		if err := s.checkRequestOKTrackProperties(m, resp); err != nil {
			_ = stream.Close()
			return zero, err
		}
		r, err := onOK(stream, ok)
		if err != nil {
			return r, err
		}
		// §9.20.1, checked after onOK: for a SUBSCRIBE it registers the Track
		// Alias the publisher may already be sending on, so nothing may delay it.
		if err := s.CheckPeerParams(message.ScopeOfResponse(m.Type()), resp); err != nil {
			return zero, err
		}
		return r, nil
	}
	_ = stream.Close()
	if rerr, isErr := resp.(*message.RequestError); isErr {
		return zero, s.rejection(rerr, m.Type())
	}
	err = fmt.Errorf("moqt/session: unexpected %s in %s response", resp.Type(), m.Type())
	// §3.6: "If the subscriber receives any message other than a
	// SUBSCRIBE_TRACKS_OK or a SUBSCRIBE_TRACKS_ERROR as the first message on
	// the response half of the stream, then it MUST close the session with a
	// PROTOCOL_VIOLATION", and §4.2 the same for SUBSCRIBE_NAMESPACE (both are
	// a REQUEST_OK or REQUEST_ERROR on the wire).
	if t := m.Type(); t == message.TypeSubscribeNamespace || t == message.TypeSubscribeTracks {
		return zero, s.closeProtocolViolation(err)
	}
	return zero, err
}

// responseFirst reports whether the response to a request of type t MUST be
// the first message on its stream: to SUBSCRIBE_NAMESPACE and SUBSCRIBE_TRACKS
// (§4.2), and to PUBLISH_NAMESPACE (§4.1).
func responseFirst(t message.Type) bool {
	return t == message.TypePublishNamespace || t == message.TypeSubscribeNamespace ||
		t == message.TypeSubscribeTracks
}

// replayStream is a request stream whose reads begin with a message already
// read off it. A handle's Stream is one after an early GOAWAY.
type replayStream struct {
	Stream

	r io.Reader
}

func (s *replayStream) Read(p []byte) (int, error) { return s.r.Read(p) }

// replayMessage returns stream with m put back ahead of what it has left.
func replayMessage(stream Stream, m message.Message) Stream {
	var buf bytes.Buffer
	_ = message.Marshal(&buf, m) // a message just parsed re-encodes
	return &replayStream{Stream: stream, r: io.MultiReader(&buf, stream)}
}

// UpdateRequest sends a REQUEST_UPDATE (§9.5) with a fresh Request ID (§6.4.2.1)
// on an established request stream and awaits its REQUEST_OK or REQUEST_ERROR
// (*RequestRejectedError). params carries only the fields to change. The
// stream is left open either way. A ctx done before the call fails it with
// ctx.Err(), and nothing is sent.
//
// UpdateRequest reads the response directly, so it MUST NOT run concurrently
// with another reader of the stream; use [RequestBroker.Update] when the
// stream needs a standing reader.
func (s *Session) UpdateRequest(
	ctx context.Context,
	stream Stream,
	params message.Parameters,
) (*message.RequestOK, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("moqt/session: REQUEST_UPDATE not sent: %w", err)
	}
	if err := message.Marshal(stream, &message.RequestUpdate{
		RequestID:  s.AllocRequestID(),
		Parameters: params,
	}); err != nil {
		return nil, fmt.Errorf("moqt/session: write REQUEST_UPDATE: %w", err)
	}
	resp, err := s.readResponse(ctx, stream)
	if err != nil {
		return nil, fmt.Errorf("moqt/session: read REQUEST_UPDATE response: %w", err)
	}
	return s.mapUpdateResponse(resp)
}

// CheckPeerParams checks the Message Parameters of a peer message m against
// scope (§9.20.1), §9.20's duplicate rule and the values the draft makes
// session-fatal (see [message.Parameters.CheckScope]). On a violation it
// closes the session with PROTOCOL_VIOLATION and returns the error; a value
// that does not parse never gets here, since parsing m already failed. Only
// Parameters built by hand can carry one, closed with KEY_VALUE_FORMATTING_ERROR.
//
// The session checks the messages it reads itself; callers that read a
// request stream with [message.Parse] call it for what they read.
func (s *Session) CheckPeerParams(scope message.ParamScope, m message.Message) error {
	params, ok := message.ParamsOf(m)
	if !ok {
		return nil
	}
	if err := params.CheckScope(scope); err != nil {
		if errors.Is(err, message.ErrValueFormatting) {
			_ = s.Close(moqt.SessionKeyValueFormattingError, err.Error())
			return err
		}
		return s.closeProtocolViolation(err)
	}
	return nil
}

// emptyPropertiesOK names the REQUEST_OK answering req when §9.3 says its
// Track Properties are empty ("they are empty in PUBLISH_OK,
// REQUEST_UPDATE_OK, SUBSCRIBE_NAMESPACE_OK and PUBLISH_NAMESPACE_OK"). A nil
// req, a SUBSCRIBE or a FETCH means a REQUEST_UPDATE_OK. SUBSCRIBE_TRACKS
// reports false: req alone cannot tell its first OK from an update's, so
// callers that can pass nil for the latter.
func emptyPropertiesOK(req message.Message) (string, bool) {
	switch req.(type) {
	case nil, *message.Subscribe, *message.Fetch:
		return "REQUEST_UPDATE_OK", true
	case *message.Publish:
		return "PUBLISH_OK", true
	case *message.PublishNamespace:
		return "PUBLISH_NAMESPACE_OK", true
	case *message.SubscribeNamespace:
		return "SUBSCRIBE_NAMESPACE_OK", true
	}
	return "", false
}

// checkRequestOKTrackProperties closes the session with PROTOCOL_VIOLATION
// when a received REQUEST_OK answering req (nil for a REQUEST_UPDATE) carries
// Track Properties §9.3 says are empty.
func (s *Session) checkRequestOKTrackProperties(req, resp message.Message) error {
	ok, isOK := resp.(*message.RequestOK)
	if !isOK || len(ok.TrackProperties) == 0 {
		return nil
	}
	name, empty := emptyPropertiesOK(req)
	if !empty {
		return nil
	}
	return s.closeProtocolViolation(fmt.Errorf("moqt/session: Track Properties in %s", name))
}

// Reply marshals a response message onto the request's stream and leaves it
// open. Use RejectError or Stream.Close to end the send direction.
//
// A REQUEST_OK carrying Track Properties where §9.3 says they are empty is
// refused with [ErrTrackPropertiesNotAllowed] and nothing is written. On a
// SUBSCRIBE_TRACKS stream, every REQUEST_OK after the first sent through Reply
// counts as a REQUEST_UPDATE_OK.
func (r *Request) Reply(msg message.Message) error {
	ok, isOK := msg.(*message.RequestOK)
	if isOK && len(ok.TrackProperties) > 0 {
		answering := r.First
		if _, st := answering.(*message.SubscribeTracks); st && r.okSent.Load() {
			answering = nil // a REQUEST_UPDATE_OK
		}
		if name, empty := emptyPropertiesOK(answering); empty {
			return fmt.Errorf("%w: %s", ErrTrackPropertiesNotAllowed, name)
		}
	}
	if err := message.Marshal(r.Stream, msg); err != nil {
		return err
	}
	if isOK {
		r.okSent.Store(true)
	}
	return nil
}

// RejectError writes a REQUEST_ERROR with Retry Interval 0 (§9.4.2) and FINs
// the stream (§6.4.2.3). It does not stop reading, which would cancel the
// request instead: what the requester sends until its own FIN is read and
// discarded, so the stream must not be read after RejectError. If the
// REQUEST_ERROR cannot be written, the stream is reset with INTERNAL_ERROR
// instead so the requester is not left waiting. Use [Request.Reject] to invite
// a retry.
func (r *Request) RejectError(code moqt.RequestErrorCode, reason string) error {
	return r.Reject(&RequestRejectedError{Code: code, Reason: reason})
}

// Reject is [Request.RejectError] with rej's Code, Reason, RetryInterval and,
// for REDIRECT, Redirect (§9.4.2). Nothing is written, and an error returned,
// when the Redirect does not match the code, or is one the peer MUST close the
// session for (§9.4.1): a Connect URI sent to a server, or a Track Name for a
// namespace-scoped request.
func (r *Request) Reject(rej *RequestRejectedError) error {
	m := &message.RequestError{
		ErrorCode:     rej.Code,
		RetryInterval: rej.RetryInterval,
		ErrorReason:   rej.Reason,
		Redirect:      rej.Redirect,
	}
	if err := m.ValidateRedirect(); err != nil {
		return fmt.Errorf("moqt/session: Reject: %w", err)
	}
	// Refuse what the peer would have to close the session for.
	if rej.Redirect != nil {
		if err := redirectViolation(rej.Redirect, r.First.Type(), r.s.role == roleClient); err != nil {
			return fmt.Errorf("moqt/session: Reject: %w", err)
		}
	}
	if err := message.Marshal(r.Stream, m); err != nil {
		resetStream(r.Stream)
		return err
	}
	// §6.4.2.3: "it SHOULD send a REQUEST_ERROR and FIN the stream". No
	// STOP_SENDING: that cancels the request (§6.4.2.3), and a peer may drop
	// the stream on it with the REQUEST_ERROR unread, as imquic does.
	err := r.Stream.Close()
	go drainRejected(r.Stream)
	return err
}

// drainRejected reads a rejected request's stream until the requester FINs or
// resets it (§6.4.2.2), or the connection ends, discarding what arrives. quic-go
// frees a stream, and returns its credit to the requester, only once both
// directions are done, so unread it would hold that credit until the session
// ends.
func drainRejected(s Stream) {
	_, _ = io.Copy(io.Discard, s)
}

// AcceptSubscribe accepts an inbound SUBSCRIBE (§9.6): it writes
// SUBSCRIBE_OK and returns a [Publication] bound to its Track Alias. r.First
// MUST be a *message.Subscribe.
//
// ok may be nil for the all-default reply; a zero TrackAlias is allocated with
// [Session.AllocOutboundTrackAlias].
func (r *Request) AcceptSubscribe(ok *message.SubscribeOK) (*Publication, error) {
	sub, isSub := r.First.(*message.Subscribe)
	if !isSub {
		return nil, fmt.Errorf("moqt/session: AcceptSubscribe on a %s request", r.First.Type())
	}
	if ok == nil {
		ok = &message.SubscribeOK{}
	}
	if ok.TrackAlias == 0 {
		ok.TrackAlias = r.s.AllocOutboundTrackAlias()
	}
	if err := message.Marshal(r.Stream, ok); err != nil {
		return nil, fmt.Errorf("moqt/session: write SUBSCRIBE_OK: %w", err)
	}
	return newPublication(r.s, r.Stream, sub.RequestID, ok.TrackAlias, sub.Parameters, ok.Parameters), nil
}

// AcceptPublish accepts an inbound PUBLISH (§9.8): it registers the Track
// Alias (§3.1.3), replies REQUEST_OK and returns an [IncomingPublication].
// r.First MUST be a *message.Publish.
//
// Track Properties that fail validation (see
// [WithKnownMandatoryTrackProperties]) are rejected with REQUEST_ERROR —
// UNSUPPORTED_EXTENSION for an unknown Mandatory Track Property (§3.7),
// INTERNAL_ERROR for ones that do not parse — and the error returned. A
// session-fatal value (§10.5, §10.6) closed the session in AcceptRequest. An
// alias collision closes the session with DUPLICATE_TRACK_ALIAS and returns
// *ErrDuplicateTrackAlias (§3.1.3).
func (r *Request) AcceptPublish() (*IncomingPublication, error) {
	pub, isPub := r.First.(*message.Publish)
	if !isPub {
		return nil, fmt.Errorf("moqt/session: AcceptPublish on a %s request", r.First.Type())
	}
	if err := r.s.validateTrackProperties(pub.TrackProperties, "PUBLISH"); err != nil {
		_ = r.RejectError(TrackPropertiesRejectCode(err), err.Error())
		return nil, err
	}
	key := track.NewKey(pub.Namespace, pub.Name)
	if err := r.s.RegisterInboundTrack(pub.TrackAlias, key, pub.TrackProperties); err != nil {
		return nil, err
	}
	if err := message.Marshal(r.Stream, &message.RequestOK{}); err != nil {
		// Never Established (§3.1), so the alias is not held (§3.1.3).
		r.s.UnregisterInboundTrackAlias(pub.TrackAlias)
		return nil, fmt.Errorf("moqt/session: write PUBLISH REQUEST_OK: %w", err)
	}
	// The publisher may send REQUEST_UPDATE (§9.5) and PUBLISH_STATE_NOTIFY
	// (§9.10).
	return &IncomingPublication{
		Stream:       r.Stream,
		s:            r.s,
		requestID:    pub.RequestID,
		peerUpdate:   true,
		peerNotify:   true,
		updateScope:  message.ScopeUpdateFromPublisher,
		inboundAlias: pub.TrackAlias,
		holdsAlias:   true,
		alias:        pub.TrackAlias,
	}, nil
}
