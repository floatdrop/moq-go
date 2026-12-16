package registry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
)

// SubState is the lifecycle phase of an upstream or downstream subscription
// as managed by the relay. The relay only ever observes two phases, so the
// model is deliberately just those two:
//
//   - SubEstablished: peer accepted; objects may flow.
//   - SubTerminated:  closed cleanly or by error; no further transitions.
//
// The relay constructs an UpstreamSub / DownstreamSub only once the peer has
// already accepted (it sends SUBSCRIBE_OK for a downstream sub; an upstream
// sub is built from the SUBSCRIBE_OK it received), so there is no observable
// "constructed but not yet established" phase to model — subs are born
// Established and the only transition is the one-way move to Terminated (see
// [Subscription.Terminate]).
//
// The state intentionally does NOT track per-object forwarding decisions.
// Those are fanout concerns expressed via the [message.LocationFilter]
// / Forward-state fields on the concrete [UpstreamSub] / [DownstreamSub]
// structs.
type SubState int

const (
	// SubTerminated is the absorbing state. Either the peer ended the
	// subscription (UNSUBSCRIBE / SUBSCRIBE_DONE / PUBLISH_DONE /
	// SUBSCRIBE_ERROR / PUBLISH_ERROR), the underlying request stream
	// died, or the relay tore the subscription down (auth failure,
	// session close, Stop). Once here, the registry slot can be removed
	// safely by the owning goroutine. It is the zero value so a
	// bare-struct subscription is never mistaken for live; the
	// constructors set SubEstablished explicitly.
	SubTerminated SubState = iota

	// SubEstablished means the subscription is live: objects can be
	// forwarded and REQUEST_UPDATE / UNSUBSCRIBE can be sent.
	SubEstablished
)

// String returns "Established" or "Terminated".
func (s SubState) String() string {
	switch s {
	case SubEstablished:
		return "Established"
	case SubTerminated:
		return "Terminated"
	default:
		return fmt.Sprintf("SubState(%d)", int(s))
	}
}

// Subscription is the embedded common state for [UpstreamSub] and
// [DownstreamSub]. It centralises the mutex, the state field, and the
// terminate latch so the two concrete types only have to add their
// direction-specific fields.
//
// Locking discipline:
//
//   - State, ForwardState, and Filter are guarded by mu.
//   - The Session and Stream references are set once at construction and
//     are read-only thereafter; they are not protected.
//   - Callers that read multiple fields together (e.g. State + Filter
//     during fanout) should hold the lock themselves rather than reading
//     fields individually.
type Subscription struct {
	mu sync.RWMutex

	// state is the current lifecycle phase. Set to SubEstablished by the
	// constructors and moved one-way to SubTerminated via Terminate.
	state SubState

	// ID is unique within the relay process. It serves as the stable
	// removal handle in the Track Registry; see [TrackRegistry.RemoveUpstream].
	// Set once at construction; read-only.
	ID uint64

	// RequestID is the MOQT Request ID (§6.4.2.1) of the SUBSCRIBE / PUBLISH
	// that opened this subscription's request stream, kept for identity
	// and diagnostics. (A REQUEST_UPDATE rides the same stream but consumes
	// a fresh ID from the sender's space, §6.4.2.1 — the stream, not the ID,
	// names the request being updated.) Set once at construction; read-only.
	RequestID uint64

	// Session is the MOQT session that owns this subscription's request
	// stream. Read-only after construction.
	Session *session.Session

	// Stream is the bidi request stream the SUBSCRIBE / PUBLISH was
	// issued on. The owning goroutine (the session handler's request
	// loop) is the sole writer; the relay reads from it to observe
	// peer-side updates (REQUEST_UPDATE, UNSUBSCRIBE, PUBLISH_DONE,
	// etc.). Read-only after construction; the goroutine that owns the
	// stream closes it.
	Stream session.Stream

	// TrackAlias is the alias the relay assigned to this subscription on
	// its side of the wire (§3.1.3). For UpstreamSub it is the alias the
	// publisher uses when sending objects to us; for DownstreamSub it is
	// the alias we use when sending objects to the subscriber. Aliases
	// are per-direction, per-session — the fanout remaps between them.
	// Set once at construction; read-only.
	TrackAlias uint64

	// forwardState is the §7.2 Forward flag the peer most recently
	// requested. 1 = deliver objects, 0 = pause delivery. The session
	// handler updates it on REQUEST_UPDATE and the fanout consults it to
	// decide whether to write objects out.
	forwardState int
}

// Terminate moves the subscription to [SubTerminated], returning true on the
// first call and false on every subsequent call. The one-shot latch lets a
// caller run teardown that must happen exactly once (e.g. emitting a single
// PUBLISH_DONE) without coordinating with other goroutines; it is safe to
// call concurrently from any goroutine.
func (s *Subscription) Terminate() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == SubTerminated {
		return false
	}
	s.state = SubTerminated
	return true
}

// State returns the current lifecycle phase.
func (s *Subscription) State() SubState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state
}

// IsEstablished reports whether the subscription is in [SubEstablished].
// Convenience wrapper for fanout / handler code that only cares whether
// objects may flow.
func (s *Subscription) IsEstablished() bool {
	return s.State() == SubEstablished
}

// IsTerminated reports whether the subscription is in [SubTerminated].
// Convenience wrapper for cleanup paths.
func (s *Subscription) IsTerminated() bool {
	return s.State() == SubTerminated
}

// SetForwardState updates the §7.2 Forward flag. The value is not validated
// here (§9.20.18's FORWARD is 0 or 1).
func (s *Subscription) SetForwardState(v int) {
	s.mu.Lock()
	s.forwardState = v
	s.mu.Unlock()
}

// ForwardState returns the most recently set §7.2 Forward flag.
func (s *Subscription) ForwardState() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.forwardState
}

// ---------------------------------------------------------------------------
// UpstreamSub / DownstreamSub
// ---------------------------------------------------------------------------

// UpstreamSub represents one subscription the relay holds against a
// publisher: the relay issued a SUBSCRIBE upstream after either a local
// downstream SUBSCRIBE or an explicit PUBLISH / PUBLISH_NAMESPACE from a
// publishing peer.
//
// The Filter is the upstream-side §3.3.1 filter the relay chose for this
// subscription. Per §7.4 the relay typically subscribes upstream with the
// "Largest Object" filter so disparate downstream filters don't churn the
// upstream subscription.
//
// Embedding [Subscription] gives UpstreamSub its state machine, ID, Session,
// Stream, TrackAlias, and ForwardState fields for free.
type UpstreamSub struct {
	Subscription

	Input *StreamTally

	// Filter is the §3.3.1 filter the relay used in its upstream
	// SUBSCRIBE. nil means "filter unset" (i.e. the subscription has not
	// been sent yet); once set, the value is owned by the subscription
	// and must not be mutated externally.
	Filter *message.LocationFilter

	// FetchCapable marks an upstream the relay reached via an on-demand
	// SUBSCRIBE (a relay/origin, set in subscribeUpstream) — one expected to
	// answer FETCH, so the FETCH responder may stitch evicted ranges from it.
	// It stays false for a directly-connected leaf publisher, which pushes
	// live objects and does not serve FETCH.
	FetchCapable bool

	// Relay marks an upstream on a relay Discovery resolved rather than on a
	// publisher of this relay's own: a peer relay's FETCH does not stitch
	// from it, so two relays carrying a track from each other do not pass a
	// FETCH back and forth.
	Relay bool

	// OnDemand marks an upstream subscription the relay itself opened via
	// SUBSCRIBE to serve downstream subscribers (§7.4 aggregation). Such a
	// subscription exists only for its downstreams: when the last one
	// leaves, the registry tears it down ([UpstreamSub.CloseOnDemand]) so
	// the publisher stops streaming into a void. It stays false for
	// PUBLISH-fed upstreams, whose stream is owned by the publisher.
	OnDemand bool

	// Broker owns the request stream's read side (via
	// [session.RequestBroker.Serve], run by the relay's per-upstream reader
	// goroutine) and serializes every relay write on the stream — §9.5
	// REQUEST_UPDATEs via [UpstreamSub.Update] and other control messages
	// via [UpstreamSub.WriteMessage] must not interleave. nil only for
	// literal-constructed test fixtures; [NewUpstreamSub] always builds one.
	Broker *session.RequestBroker

	// done is the PUBLISH_DONE the upstream sent, nil until it does. Guarded
	// by the embedded Subscription's mu.
	done *message.PublishDone
}

// SetPublishDone records the PUBLISH_DONE (§9.9) the upstream ended this
// subscription with.
func (u *UpstreamSub) SetPublishDone(pd *message.PublishDone) {
	u.mu.Lock()
	u.done = pd
	u.mu.Unlock()
}

// PublishDone returns what [UpstreamSub.SetPublishDone] recorded.
func (u *UpstreamSub) PublishDone() *message.PublishDone {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.done
}

// DownstreamDoneCode is the PUBLISH_DONE status code the relay sends its
// subscribers when a track's last upstream ended with upstream (nil: without
// a PUBLISH_DONE, which counts as TRACK_ENDED). §12.4: "SHOULD use a relevant
// status code". A code about the track passes through; one about the relay's
// own upstream subscription, or an unknown one, becomes INTERNAL_ERROR.
func DownstreamDoneCode(upstream *message.PublishDone) moqt.PublishDoneCode {
	if upstream == nil {
		return moqt.PublishDoneTrackEnded
	}
	switch upstream.StatusCode {
	case moqt.PublishDoneTrackEnded, moqt.PublishDoneMalformedTrack:
		return upstream.StatusCode
	case moqt.PublishDoneInternalError, moqt.PublishDoneUnauthorized, moqt.PublishDoneGoingAway,
		moqt.PublishDoneTooFarBehind, moqt.PublishDoneExpired, moqt.PublishDoneUpdateFailed,
		moqt.PublishDoneExcessiveLoad:
		return moqt.PublishDoneInternalError
	}
	return moqt.PublishDoneInternalError // a code this relay does not know
}

// updateResponseTimeout bounds the wait for the §9.5 REQUEST_OK /
// REQUEST_ERROR after Update writes a REQUEST_UPDATE. A conforming peer
// always answers; the bound keeps a peer that never does from wedging the
// dispatch loop the Update call runs on.
const updateResponseTimeout = 5 * time.Second

// Update sends a REQUEST_UPDATE (§9.5) on the upstream request stream and
// awaits the single REQUEST_OK / REQUEST_ERROR the spec mandates, bounded
// by [updateResponseTimeout] (tightened further by any earlier deadline on
// ctx). It delegates to the sub's [session.RequestBroker]; the response is
// delivered by the relay's per-upstream Serve loop. A REQUEST_ERROR is
// surfaced as a [session.RequestRejectedError]; a closed stream as
// [session.ErrRequestStreamClosed].
func (u *UpstreamSub) Update(ctx context.Context, params message.Parameters) (*message.RequestOK, error) {
	if u.Broker == nil {
		return nil, session.ErrRequestStreamClosed
	}
	ctx, cancel := context.WithTimeout(ctx, updateResponseTimeout)
	defer cancel()
	return u.Broker.Update(ctx, params)
}

// WriteMessage marshals a control message onto the upstream request stream
// under the broker's write lock — the same lock that serializes Update's
// REQUEST_UPDATE writes. session.Stream does not serialize concurrent
// writers, so every relay write on this stream after the request is
// accepted must go through here or Update.
func (u *UpstreamSub) WriteMessage(msg message.Message) error {
	if u.Broker == nil {
		return session.ErrRequestStreamClosed
	}
	return u.Broker.WriteMessage(msg)
}

// CloseOnDemand tears down an on-demand upstream subscription after its
// last downstream left by cancelling the request (§3.1: "by sending
// STOP_SENDING"). Idempotent; must be called without registry locks held
// (stream I/O).
func (u *UpstreamSub) CloseOnDemand() {
	u.Cancel(moqt.StreamResetCancelled)
}

// Cancel ends the relay's subscription to this upstream by resetting both
// directions of its request stream with code (§6.4.2.3). Idempotent; must be
// called without registry locks held (stream I/O).
func (u *UpstreamSub) Cancel(code moqt.StreamResetCode) {
	u.Terminate()
	if u.Broker == nil {
		return
	}
	u.Broker.Close(code)
}

// NewUpstreamSub constructs an UpstreamSub in [SubEstablished] with the given
// identity fields. The relay only builds an UpstreamSub once the upstream
// SUBSCRIBE_OK has arrived (the TrackAlias comes from it), so the
// subscription is live from construction.
//
// requestID is the §6.4.2.1 Request ID of the SUBSCRIBE / PUBLISH that opened
// the request stream, recorded for identity and diagnostics.
//
// The Forward State starts at 1: an omitted FORWARD means 1 (§9.20.18), and
// the relay's upstream requests never carry it.
//
// broker owns the request stream's reads, set up by the caller: the
// [session.Subscription]'s own for the relay's SUBSCRIBE, so the session
// releases its Track Alias when it ends (§3.1.3).
func NewUpstreamSub(
	id uint64,
	sess *session.Session,
	stream session.Stream,
	broker *session.RequestBroker,
	trackAlias, requestID uint64,
) *UpstreamSub {
	return &UpstreamSub{
		state:        SubEstablished,
		ID:           id,
		RequestID:    requestID,
		Session:      sess,
		Stream:       stream,
		TrackAlias:   trackAlias,
		forwardState: 1,
		Broker:       broker,
	}
}

// SetFilter installs the upstream filter. Callers must not mutate the filter
// after handing it over.
func (u *UpstreamSub) SetFilter(f *message.LocationFilter) {
	u.mu.Lock()
	u.Filter = f
	u.mu.Unlock()
}

// GetFilter returns the currently installed filter (or nil).
func (u *UpstreamSub) GetFilter() *message.LocationFilter {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.Filter
}

// DownstreamSub represents one subscription the relay holds for a
// subscriber: the relay accepted a SUBSCRIBE from the peer and is now
// responsible for forwarding objects, applying the §3.3.1 filter, honouring
// priority (§5.1) and group order (§9.20.8), and respecting the Forward flag
// (§7.2).
type DownstreamSub struct {
	Subscription

	Output Output

	// EnqueueDatagram hands an immutable Object to the connection's bounded
	// writer without transport I/O. The relay installs it before registration;
	// the writer owns BeginDatagram / EndDatagram, including queued Objects.
	EnqueueDatagram func(message.ObjectDatagram, time.Time)

	// writeMu serializes control-message writes on Stream.
	// session.Stream does not serialize concurrent writers and one
	// Marshal is multiple stream Writes, but two goroutines legitimately
	// write here: the subscriber's request handler (via WriteMessage) and
	// termination (PUBLISH_DONE via TerminateWithPublishDone).
	writeMu sync.Mutex

	// okSent records that the §9.7 SUBSCRIBE_OK went out, or that the
	// relay's own PUBLISH opened the stream (OpenedByPublish); guarded by
	// writeMu. A termination consults it: without a prior response it
	// answers with REQUEST_ERROR instead of PUBLISH_DONE.
	okSent bool

	// Filter is the §3.3.1 filter the subscriber declared. The fanout
	// consults it on every object to decide whether to forward. nil
	// means "no filter installed" — the relay treats the subscription
	// as unfiltered (delivers every object on the track).
	Filter *message.LocationFilter

	// rangeFilters holds the §3.3.2 Range Filters the subscriber declared
	// (Subgroup ID / Object ID / Publisher Priority / Object Property). The
	// fanout ANDs them with Filter per object. nil = no range restriction.
	// Guarded by mu; access via SetRangeFilters / GetRangeFilters.
	rangeFilters *message.RangeFilterSet

	// deliveryTimeouts holds the §9.20.3 / §9.20.4 values the subscriber asked
	// for. The fanout resolves them against the publisher's Track-level pair
	// (§5.2: the smaller of the two non-zero values) once per subgroup stream it
	// opens. Guarded by mu; access via SetDeliveryTimeouts / GetDeliveryTimeouts.
	deliveryTimeouts message.DeliveryTimeouts

	// LargestAtSubscribe is the largest object the relay had observed on
	// this track when the SUBSCRIBE was accepted (§3.1.4). Filters resolve
	// their start against it, not the live watermark, so the start does not
	// drift as objects arrive.
	LargestAtSubscribe message.Location

	// HasLargestAtSubscribe is false when no objects had been delivered
	// on the track at SUBSCRIBE time. Per §3.1.4, the Next Object and
	// relative-start filters fall back to {0,0} in that case.
	HasLargestAtSubscribe bool

	// Priority is the §5.1 Subscriber Priority the peer asked for. Lower
	// numeric values mean higher delivery priority. Folded into the §5.1.2
	// stream-scheduling key by [DownstreamSub.EffectiveStreamPriority].
	// Default per §5.1 / §9.20.7 is 128 (mid-range), set in NewDownstreamSub.
	Priority uint8

	// GroupOrder is the Group Order preference (§5.1, §9.20.8), encoded as
	// 0x1 = ascending, 0x2 = descending. It drives the group-order
	// tie-breaker in both reorder-capable paths (FETCH responses) and the
	// §5.1.2 rule-3 GroupKey of the subgroup-stream scheduling priority.
	// Default per §5.1.1: the publisher's preference, which the relay fills in
	// from the Track Properties before registering the subscription; zero
	// until then, read as Ascending.
	GroupOrder uint8

	// omitProperties records INCLUDE_PROPERTIES=0; see
	// [DownstreamSub.IncludesProperties].
	omitProperties atomic.Bool

	// streamsOpened counts the data streams opened for this subscription,
	// for the §9.9 Stream Count; streamsOpening counts opens in flight and
	// streamsOpen the opened streams not yet closed. pendingDone is a
	// PUBLISH_DONE waiting for them. Guarded by mu, the same lock as the
	// lifecycle state, so no stream is counted after termination.
	streamsOpened  uint64
	streamsOpening int
	streamsOpen    int
	// datagramsSending counts datagram sends in flight.
	datagramsSending int
	pendingDone      *pendingPublishDone

	// cancelled is done once the request ends; see [DownstreamSub.Cancel].
	cancelled context.Context
	cancel    context.CancelFunc
}

// pendingPublishDone is a termination's PUBLISH_DONE, held until the last of
// the subscription's streams closes.
type pendingPublishDone struct {
	code   moqt.PublishDoneCode
	reason string
}

// BeginStream reserves the open of one data stream for this subscription. It
// returns false once the subscription is terminated: the caller must not open
// the stream. Each true must be paired with one [DownstreamSub.EndStream].
func (d *DownstreamSub) BeginStream() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.state == SubTerminated {
		return false
	}
	d.streamsOpening++
	return true
}

// EndStream completes a [DownstreamSub.BeginStream], counting the stream if
// it was opened. An opened stream must later be reported to
// [DownstreamSub.StreamClosed].
func (d *DownstreamSub) EndStream(opened bool) {
	d.mu.Lock()
	d.streamsOpening--
	if opened {
		d.streamsOpened++
		d.streamsOpen++
	}
	done, count := d.takeReadyDoneLocked()
	d.mu.Unlock()
	d.sendPublishDone(done, count)
}

// StreamClosed reports that one of the subscription's opened data streams has
// been closed (FIN) or reset.
func (d *DownstreamSub) StreamClosed() {
	d.mu.Lock()
	d.streamsOpen--
	done, count := d.takeReadyDoneLocked()
	d.mu.Unlock()
	d.sendPublishDone(done, count)
}

// BeginDatagram reserves one datagram send for this subscription (§9.9:
// PUBLISH_DONE waits until the sender "has no further datagrams to send"). It
// returns false once the subscription is terminated, and the caller must not
// send. Each true must be paired with one [DownstreamSub.EndDatagram].
func (d *DownstreamSub) BeginDatagram() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.state == SubTerminated {
		return false
	}
	d.datagramsSending++
	return true
}

// EndDatagram completes a [DownstreamSub.BeginDatagram].
func (d *DownstreamSub) EndDatagram() {
	d.mu.Lock()
	d.datagramsSending--
	done, count := d.takeReadyDoneLocked()
	d.mu.Unlock()
	d.sendPublishDone(done, count)
}

// takeReadyDoneLocked returns and clears the pending PUBLISH_DONE and its
// Stream Count once no stream is open or opening and no datagram is being
// sent; nil otherwise. The caller holds mu.
func (d *DownstreamSub) takeReadyDoneLocked() (*pendingPublishDone, uint64) {
	if d.pendingDone == nil || d.streamsOpen > 0 || d.streamsOpening > 0 || d.datagramsSending > 0 {
		return nil, 0
	}
	done := d.pendingDone
	d.pendingDone = nil
	return done, d.streamsOpened
}

// NewDownstreamSub constructs a DownstreamSub in [SubEstablished]: the relay
// accepts the subscriber's SUBSCRIBE (replying SUBSCRIBE_OK) before building
// the sub, so it is live from construction.
//
// Forward State defaults to 1: an omitted FORWARD means 1 (§9.20.18).
// installSubscribeParams overrides this to 0 only when the peer explicitly
// sends FORWARD=0, and REQUEST_UPDATE can flip it later (§7.2 / §9.5).
func NewDownstreamSub(id uint64, sess *session.Session, stream session.Stream, trackAlias uint64) *DownstreamSub {
	cancelled, cancel := context.WithCancel(context.Background())
	return &DownstreamSub{
		cancelled:    cancelled,
		cancel:       cancel,
		state:        SubEstablished,
		ID:           id,
		Session:      sess,
		Stream:       stream,
		TrackAlias:   trackAlias,
		forwardState: 1,
		// §9.20.7: SUBSCRIBER_PRIORITY defaults to 128 (mid-range) when
		// the peer omits the parameter. installSubscribeParams overrides
		// this only when the SUBSCRIBE / REQUEST_UPDATE carries an explicit
		// value (including an explicit 0, the highest priority).
		Priority: 128,
	}
}

// SetFilter installs the downstream filter. Callers must not mutate the
// filter after handing it over.
func (d *DownstreamSub) SetFilter(f *message.LocationFilter) {
	d.mu.Lock()
	d.Filter = f
	d.mu.Unlock()
}

// GetFilter returns the currently installed filter (or nil).
func (d *DownstreamSub) GetFilter() *message.LocationFilter {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.Filter
}

// SetDeliveryTimeouts records the §9.20.3 / §9.20.4 delivery timeouts the
// subscriber asked for. A zero dimension means "no timeout" per §5.2.
func (d *DownstreamSub) SetDeliveryTimeouts(t message.DeliveryTimeouts) {
	d.mu.Lock()
	d.deliveryTimeouts = t
	d.mu.Unlock()
}

// GetDeliveryTimeouts returns the delivery timeouts the subscriber asked for.
// The zero value means the subscriber requested none, which leaves the
// publisher's Track-level values to stand on their own (§5.2).
func (d *DownstreamSub) GetDeliveryTimeouts() message.DeliveryTimeouts {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.deliveryTimeouts
}

// GetRangeFilters returns the subscription's current §3.3.2 Range Filters, nil
// when it has none.
func (d *DownstreamSub) GetRangeFilters() *message.RangeFilterSet {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.rangeFilters
}

// SetRangeFilters installs the subscription's Range Filters (§3.3.2), which the
// fanout ANDs with the Location filter and Forward gate per object (read
// directly under mu by ForwardDecision). nil clears them (no range restriction).
func (d *DownstreamSub) SetRangeFilters(f *message.RangeFilterSet) {
	d.mu.Lock()
	d.rangeFilters = f
	d.mu.Unlock()
}

// SetPriority records the §5.1 Subscriber Priority. Updated when the peer
// sends a REQUEST_UPDATE.
func (d *DownstreamSub) SetPriority(p uint8) {
	d.mu.Lock()
	d.Priority = p
	d.mu.Unlock()
}

// SetIncludeProperties records INCLUDE_PROPERTIES (§9.20.21), set once from
// the SUBSCRIBE or SUBSCRIBE_TRACKS.
func (d *DownstreamSub) SetIncludeProperties(include bool) { d.omitProperties.Store(!include) }

// IncludesProperties reports whether the subscriber wants Track Properties
// (INCLUDE_PROPERTIES omitted or 1). One that does not also lacks the track's
// DEFAULT_PUBLISHER_PRIORITY (§10.4), so objects carry the priority inline.
func (d *DownstreamSub) IncludesProperties() bool { return !d.omitProperties.Load() }

// SetGroupOrder records the Group Order (§9.20.8), set once from the SUBSCRIBE
// (§5.1.1: it "cannot be changed").
func (d *DownstreamSub) SetGroupOrder(o uint8) {
	d.mu.Lock()
	d.GroupOrder = o
	d.mu.Unlock()
}

// SetLargestAtSubscribe records the largest-object snapshot captured when
// the subscription was accepted. The fanout feeds this into the §3.3.1
// filter evaluator so LargestObject / NextGroupStart filters resolve
// against a stable subscribe-time anchor rather than the live watermark.
func (d *DownstreamSub) SetLargestAtSubscribe(loc message.Location, hasLargest bool) {
	d.mu.Lock()
	d.LargestAtSubscribe = loc
	d.HasLargestAtSubscribe = hasLargest
	d.mu.Unlock()
}

// EffectiveStreamPriority builds the composite §5.1.2 scheduling key for one
// subgroup stream of this subscription, which the relay pushes down to the
// transport via [session.PrioritizedSendStream.SetSendPriority].
//
// All four §5.1.2 rules are encoded in the returned [session.StreamPriority],
// compared lexicographically (lower is higher priority):
//
//  1. Subscriber: this subscription's SUBSCRIBER_PRIORITY (default 128).
//  2. Publisher:  publisherPriority — the byte the subgroup carries
//     (SubgroupHeader.PublisherPriority), already resolved to the track's
//     §10.4 default when the header omits it.
//  3. GroupKey:   groupID with this subscription's GROUP_ORDER applied —
//     bitwise-complemented for Descending so a "lower is higher priority"
//     comparison sends higher Group IDs first.
//  4. Subgroup:   subgroupID — lowest Subgroup ID in a group goes first.
//
// Rules 3+4 only define an ordering between streams of the same request, but
// the transport sees streams from every subscription; §5.1.2 leaves the
// cross-subscription tie-break implementation-defined, so feeding it the full
// key is conformant and degrades gracefully when the transport projects the
// key onto a coarser knob.
func (d *DownstreamSub) EffectiveStreamPriority(
	publisherPriority uint8,
	groupID, subgroupID uint64,
) session.StreamPriority {
	d.mu.RLock()
	sub := d.Priority
	order := message.GroupOrder(d.GroupOrder)
	d.mu.RUnlock()

	// §5.1.2 rule 3: Descending order means higher Group IDs are scheduled
	// first. Complementing the Group ID flips the numeric comparison so the
	// same "lower GroupKey is higher priority" rule yields that direction.
	// An unresolved GROUP_ORDER (zero value) is read as Ascending.
	groupKey := groupID
	if order == message.GroupOrderDescending {
		groupKey = ^groupID
	}

	return session.StreamPriority{
		Subscriber: sub,
		Publisher:  publisherPriority,
		GroupKey:   groupKey,
		Subgroup:   subgroupID,
	}
}

// ForwardVerdict is [DownstreamSub.ForwardDecision]'s answer for one Object.
// §11.3.2 allows a FIN only when the stream carried every Object of the
// Subgroup "except any Objects with Locations smaller than the subscription's
// Start Location"; every other skip means the stream must end with a reset.
type ForwardVerdict uint8

const (
	// Forward: enqueue the Object.
	Forward ForwardVerdict = iota
	// SkipBeforeStart: the Object lies before the subscription's Start
	// Location, which still allows a FIN unless the Start was raised past
	// Objects already sent (the caller can tell).
	SkipBeforeStart
	// SkipObject: a filter drops this Object only; a later one in the group
	// may still pass.
	SkipObject
	// SkipPaused: Forward State 0 omits the Object (§3.3.3).
	SkipPaused
	// SkipGroup: the Location filter puts this whole group permanently out of
	// range (§11.3.2); the stream can be reset promptly.
	SkipGroup
	// SkipEnded: the subscription is terminated (§9.9).
	SkipEnded
)

// ForwardDecision decides whether an Object goes to this subscription, under
// one lock acquisition (it runs per Object per subscriber). §3.3.3: "Pass =
// Forward AND Location Filters AND Range Filters". The Location filter uses
// the subscribe-time LargestObject snapshot, not the live watermark.
func (d *DownstreamSub) ForwardDecision(
	group, object, subgroupID uint64, priority uint8, objProps []byte,
) ForwardVerdict {
	d.mu.RLock()
	ended := d.state == SubTerminated
	paused := d.forwardState == 0
	f := d.Filter
	rf := d.rangeFilters
	largest := d.LargestAtSubscribe
	has := d.HasLargestAtSubscribe
	d.mu.RUnlock()

	switch {
	case ended:
		return SkipEnded
	case paused:
		return SkipPaused
	}
	// Location filter first, so its group-exhaustion signal (§11.3.2) governs.
	loc := message.Location{Group: group, Object: object}
	if f != nil && !f.Matches(loc, largest, has) {
		switch {
		case GroupOutOfRange(group, f):
			return SkipGroup
		case loc.Less(f.Start(largest, has)):
			return SkipBeforeStart
		}
		return SkipObject
	}
	// Range Filters (§3.3.2): per-object AND; a miss drops the object only.
	if rf != nil && !rf.MatchesObject(subgroupID, object, priority, objProps) {
		return SkipObject
	}
	return Forward
}

// GroupOutOfRange reports whether a Subgroup belonging to group is entirely
// outside the subscription's filter range — i.e. no object in that group can
// ever pass — which makes its in-flight stream eligible for a §11.3.2 reset
// (e.g. after a REQUEST_UPDATE narrowed the End Group or raised the Start
// Location to a higher group). Only the absolute filters carry a fixed range;
// the dynamic (Next Object / relative-start) and unset filters never put a
// whole group permanently out of range, so they return false.
//
// A group equal to the Start Location's group is NOT out of range even when
// the Start Location's Object rose — objects at or above it still pass, so the
// stream stays relevant and object-level filtering handles the boundary.
func GroupOutOfRange(group uint64, f *message.LocationFilter) bool {
	if f == nil {
		return false
	}
	if f.Unfiltered() || f.RelativeStart() || f.NextObject() {
		// Start derived from the largest object (or absent entirely); no fixed
		// range that puts a whole group permanently out of range.
		return false
	}
	if group < f.StartGroup {
		return true
	}
	end, ok := f.End()
	return ok && group > end.Group
}

// Cancel ends the subscription once its request has ended: the subscriber
// cancelled it (§6.4.2.3), or the session is ending. [DownstreamSub.Cancelled]
// is done, so the streams still open for it are reset ("It MUST reset any open
// streams associated with the SUBSCRIBE", §3.1.2; its fill fetch streams,
// §3.4.1). No new PUBLISH_DONE follows; one a termination left pending still
// goes out once those streams close, since it may be the request's only
// response (§6.4.2.2). Safe to call more than once, and after another
// termination.
func (d *DownstreamSub) Cancel() {
	d.mu.Lock()
	d.state = SubTerminated
	d.mu.Unlock()
	d.cancel()
}

// Cancelled is done once [DownstreamSub.Cancel] has run.
func (d *DownstreamSub) Cancelled() context.Context { return d.cancelled }

// TerminateWithPublishDone ends this downstream subscription (§9.9): the
// relay writes PUBLISH_DONE on the subscriber's request stream and FINs the
// send side. If SUBSCRIBE_OK never went out, it answers with REQUEST_ERROR
// (DOES_NOT_EXIST) instead, and [DownstreamSub.WriteSubscribeOK] then refuses
// the stale OK.
//
// First termination wins; later calls do nothing. Safe to call concurrently,
// and it does no I/O itself (see [DownstreamSub.sendPublishDone]).
//
// §9.9: "MUST NOT send PUBLISH_DONE until it has closed all streams". The
// answer waits for every stream opened or opening to be reported through
// [DownstreamSub.StreamClosed], so its Stream Count is exact.
func (d *DownstreamSub) TerminateWithPublishDone(code moqt.PublishDoneCode, reason string) {
	d.mu.Lock()
	if d.state == SubTerminated {
		d.mu.Unlock()
		return // already terminated
	}
	d.state = SubTerminated
	d.pendingDone = &pendingPublishDone{code: code, reason: reason}
	done, count := d.takeReadyDoneLocked()
	d.mu.Unlock()
	d.sendPublishDone(done, count)
}

// sendPublishDone answers the terminated request on its own goroutine, so a
// subscriber that does not read its request stream delays only its own
// answer. A nil done is a no-op.
func (d *DownstreamSub) sendPublishDone(done *pendingPublishDone, streamCount uint64) {
	if done == nil || d.Stream == nil {
		return
	}
	go func() {
		d.writeMu.Lock()
		defer d.writeMu.Unlock()
		if !d.okSent {
			// Mirror [session.Request.RejectError]: an answer that cannot be
			// written resets the stream as a failure (§12.5); once written,
			// the stream is FINned without a STOP_SENDING, which would
			// cancel the request instead (§6.4.2.3), and nothing else reads
			// it, so the requester's side is read to its FIN and discarded.
			if err := message.Marshal(d.Stream, &message.RequestError{
				ErrorCode:   moqt.RequestDoesNotExist,
				ErrorReason: done.reason,
			}); err != nil {
				d.Stream.CancelRead(uint64(moqt.StreamResetInternalError))
				d.Stream.CancelWrite(uint64(moqt.StreamResetInternalError))
				return
			}
			_ = d.Stream.Close()
			go func() { _, _ = io.Copy(io.Discard, d.Stream) }()
			return
		}
		_ = message.Marshal(d.Stream, &message.PublishDone{
			StatusCode:  done.code,
			StreamCount: streamCount,
			ErrorReason: done.reason,
		})
		_ = d.Stream.Close()
	}()
}

// WriteSubscribeOK writes the §9.7 SUBSCRIBE_OK response under the write
// lock and records that the request now has its response, so a later
// termination emits PUBLISH_DONE (§9.9) rather than a second response.
// If a termination won the race first, it returns
// [ErrSubscriptionTerminated] without writing.
func (d *DownstreamSub) WriteSubscribeOK(msg *message.SubscribeOK) error {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	if d.IsTerminated() {
		return ErrSubscriptionTerminated
	}
	if err := message.Marshal(d.Stream, msg); err != nil {
		return err
	}
	d.okSent = true
	return nil
}

// OpenedByPublish records that the relay's own PUBLISH opened this
// subscription, so it ends with PUBLISH_DONE (§9.9) rather than
// REQUEST_ERROR. Call it before registering the subscription.
func (d *DownstreamSub) OpenedByPublish() {
	d.writeMu.Lock()
	d.okSent = true
	d.writeMu.Unlock()
}

// EndRefused ends a subscription its subscriber refused (REQUEST_ERROR to the
// relay's PUBLISH, §9.8): it is terminated without a PUBLISH_DONE, even one
// already pending, and the stream is closed in both directions under writeMu.
func (d *DownstreamSub) EndRefused() {
	d.mu.Lock()
	ended := d.state != SubTerminated || d.pendingDone != nil
	d.state = SubTerminated
	d.pendingDone = nil
	d.mu.Unlock()
	if !ended {
		return // already answered
	}
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	_ = d.Stream.Close()
	d.Stream.CancelRead(uint64(moqt.StreamResetCancelled))
}

// WriteMessage marshals a control message onto the downstream request stream
// under the same lock TerminateWithPublishDone uses. Every relay write on
// this stream after the DownstreamSub is registered must go through here —
// registration makes the sub reachable by registry teardown goroutines, so
// even the SUBSCRIBE_OK reply can otherwise interleave with a PUBLISH_DONE.
//
// A write after termination fails with ErrSubscriptionTerminated: the
// termination's PUBLISH_DONE + FIN is the last thing on this stream, even
// while it waits on the subscription's data streams.
func (d *DownstreamSub) WriteMessage(msg message.Message) error {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	if d.IsTerminated() {
		return ErrSubscriptionTerminated
	}
	return message.Marshal(d.Stream, msg)
}

// ErrSubscriptionTerminated is returned by [DownstreamSub.WriteMessage] when
// the subscription has been terminated.
var ErrSubscriptionTerminated = errors.New("registry: subscription terminated")
