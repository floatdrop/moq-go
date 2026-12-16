// This file holds the relay's lifecycle scaffold: the transport-agnostic
// Listener interface, the Relay struct, and Start/Stop. The remaining
// components (Track Registry, Namespace Registry, Subscription Fanout,
// Object Cache, Discovery Store) live in sibling files and plug into this
// scaffold. See doc.go for the package overview and the file-layer map.
package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/session/memconn"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"
	"github.com/floatdrop/moq-go/pkg/relay/internal/registry"
)

// Listener yields ready-to-use MOQT transport connections. The caller is
// responsible for TLS, ALPN ("moqt-22"), and — for WebTransport — the HTTP/3
// CONNECT upgrade before returning a Conn. The relay never binds sockets or
// terminates TLS itself.
//
// Implementations of this interface live in the transport adapter packages:
//
//   - quicconn.NewListener wraps a *quic.Listener.
//   - wtconn.NewListener wraps a webtransport.Server mounted on an
//     http.Handler.
//   - sessiontest provides an in-memory pipe listener for tests.
type Listener interface {
	// Accept blocks until the next MOQT-ready Conn is available, or ctx is
	// cancelled, or the listener is closed. The returned Conn has TLS and
	// ALPN already negotiated; the relay only needs to drive the MOQT
	// SETUP handshake on top.
	Accept(ctx context.Context) (session.Conn, error)

	// Addr returns the network address the listener is bound to. May be nil
	// for purely in-process listeners.
	Addr() net.Addr

	// Close stops the listener. After Close returns, Accept must return
	// promptly with an error. Close is safe to call from any goroutine and
	// may be invoked more than once.
	Close() error
}

// discoveryWithdrawTimeout bounds [Relay.Stop]'s Discovery withdrawal. It is the
// first step of shutdown, so a backend that has gone away must not be able to
// delay the GOAWAY broadcast behind it: the advertisements expire on their own
// once the liveness TTL lapses. Deliberately far longer than the registries'
// per-call discoveryCallTimeout — this is one RPC on the shutdown path, not a
// call made under a registry lock. Worst case it adds this much to Stop on top
// of GoawayTimeout, which still leaves room inside a typical 30s orchestrator
// termination grace period.
const discoveryWithdrawTimeout = 5 * time.Second

// Config carries all relay knobs. It bundles transport-agnostic
// scheduling parameters (queue sizes, reset thresholds, cache bounds),
// pluggable hooks (Authorizer, Discovery), the GOAWAY grace period,
// and SETUP-time SessionOptions.
type Config struct {
	// GoawayTimeout is the grace period the relay grants downstream
	// sessions to migrate after Stop sends GOAWAY before forcibly closing
	// them. Zero means "do not send GOAWAY, just close" — useful in tests.
	// A connection whose SETUP has not come when Stop begins gets the same
	// grace to send it, and is closed after.
	GoawayTimeout time.Duration

	// SessionOptions are forwarded to session.Server() for every accepted
	// connection and to session.Client() for every upstream relay dial (see
	// UpstreamSessionOptions). Use this to advertise implementation name,
	// GREASE, MAX_AUTH_TOKEN_CACHE_SIZE, etc. Optional.
	SessionOptions []session.Option

	// UpstreamSessionOptions, when set, is called with the RelayAddr of each
	// peer the relay dials through [Config.Dialer], and what it returns is
	// forwarded to session.Client() after SessionOptions, never to an
	// accepted session. It carries what only a dialing relay should send: an
	// AUTHORIZATION TOKEN setup option (§9.1.4) identifying this relay to its
	// peers, say, which in SessionOptions a server would also send to every
	// client it accepts (§9.1). Called once per dial, so a credential it
	// returns can be renewed between dials. Optional.
	UpstreamSessionOptions func(relayAddr string) []session.Option

	// PeerRelay, when set, is called once for each accepted session, after
	// its SETUP, and reports whether it is another relay's: a session that
	// relay's Dialer opened, known by what its UpstreamSessionOptions sent,
	// an AUTHORIZATION TOKEN say. The relay asks no other relay on a peer
	// relay's behalf: its SUBSCRIBE and TRACK_STATUS go to this relay's own
	// publishers only, not to the relays Discovery resolves, and its FETCH
	// stitches from none of those relays. A track the relay already carries
	// is served as it is. So two relays that both advertise a namespace do
	// not ask each other for its tracks without end, which PUBLISH_NAMESPACE
	// alone "does not protect against" (§4.1). A request arriving on a
	// session this relay dialed is a peer relay's too. A client taken for a
	// peer relay narrows only its own routing. Optional: nil takes no
	// accepted session for a relay's.
	PeerRelay func(sess *session.Session) bool

	// ReportedRelay optionally supplies a display name for snapshots. Called
	// once, only for accepted sessions classified by PeerRelay. Return "" for
	// unknown. This is not a discovery address or proof of identity.
	ReportedRelay func(sess *session.Session) string

	// KnownMandatoryTrackProperties lists the Mandatory Track Property types
	// (0x4000–0x7FFF) the relay may forward; a track carrying any other is
	// refused with UNSUPPORTED_EXTENSION (§3.7). Empty (the default)
	// refuses every Mandatory Track Property. Set it here rather than with
	// session.WithKnownMandatoryTrackProperties in SessionOptions, which
	// overrides this field.
	KnownMandatoryTrackProperties []message.PropertyType

	// Logger is used for relay-level events (accept loop start/stop,
	// session setup failures, GOAWAY broadcast). If nil, slog.Default() is
	// used. Per-session loggers are derived via Logger.With(...).
	Logger *slog.Logger

	// Authorizer gates every incoming request before the relay performs
	// any state mutation. If nil, [AllowAllAuthorizer] is used, which is
	// appropriate for tests and trusted in-process deployments.
	// Production should supply a token- or session-attestation-aware
	// implementation. See [Authorizer] for the full contract.
	Authorizer Authorizer

	// Metrics receives relay lifecycle and hot-path event notifications for
	// telemetry. nil (the default) installs [NopMetrics]. See [Metrics] for
	// the contract; implementations MUST be non-blocking and safe for
	// concurrent use. An implementation may also implement
	// [ObjectQueueMetrics] for per-object fanout queue timing.
	Metrics Metrics

	// MaxFilterRanges is the MAX_FILTER_RANGES (§9.1.6) budget this relay
	// advertises in SETUP: the largest total number of Range Filter ranges
	// (§3.3.2) it will accept across every Range Filter parameter on one
	// SUBSCRIBE or FETCH. Over-budget requests are answered INVALID_FILTER.
	//
	// Zero means: use [DefaultMaxFilterRanges]. A negative value advertises 0,
	// which prohibits Range Filters outright — the session default, and the
	// reason this field exists. The filters are implemented and enforced
	// throughout, but [session.WithMaxFilterRanges] defaults to 0, so a relay
	// that never sets it rejects every Range Filter it is sent. That silently
	// disables SUBGROUP_FILTER, which is how a subscriber declines a track's
	// upper temporal layers or fetches only its base layer — a request that
	// looks supported, and is, until the SETUP budget refuses it.
	MaxFilterRanges int

	// MaxCacheSize bounds the per-track Object Cache by object count.
	// Zero means: use [registry.DefaultCacheMaxSize]. The bound is applied
	// independently to every track the relay observes; a noisy track
	// cannot evict a quiet one's entries.
	MaxCacheSize int

	// MaxCacheDuration bounds the per-track Object Cache by object age.
	// Zero means: use [registry.DefaultCacheMaxDuration]. Objects older than this
	// are eligible for time-based eviction on the next Put.
	MaxCacheDuration time.Duration

	// PauseUnwatchedPublishes pauses the publisher of a track the relay
	// accepted by PUBLISH once no downstream subscription has forwarded it
	// for this long: the relay, the subscriber of an accepted PUBLISH, sends
	// it REQUEST_UPDATE with FORWARD=0 (§3.1.1). A downstream that forwards
	// resumes it with FORWARD=1, as it resumes any paused upstream. A
	// publisher that honors the pause stops sending what nobody watches (a
	// simulcast layer no viewer takes); one that does not loses nothing.
	//
	// Zero, the default, never pauses: a publisher may count on the relay
	// receiving its Objects with nobody subscribed, to have them cached for
	// whoever comes. The delay spares a subscriber that leaves and comes back
	// at once (switching layers) a pause and a resume.
	PauseUnwatchedPublishes time.Duration

	// CacheTTLPolicy, when non-nil, may override [MaxCacheDuration] on
	// a per-track basis. See [CacheTTLPolicy] for the contract; the
	// function is invoked once per [registry.TrackEntry] at creation time and
	// never on the fanout hot path. Use this to give well-known tracks
	// (e.g. an MSF catalog track) infinite retention without changing
	// the default for everything else. [pkg/relay] does not own the
	// rule; the binary supplies it.
	CacheTTLPolicy CacheTTLPolicy

	// SendQueueSize is the per-downstream-subscriber bounded channel
	// size used by the fanout writer. Each subscriber's writer goroutine
	// consumes from this queue; the fanout publishes to all queues with
	// a non-blocking send and drops the object on overflow. A larger
	// queue absorbs more transient burst but lets a slow reader keep
	// more memory locked up.
	// Datagrams share one queue of this size per downstream session, across
	// all its subscriptions, so a congested connection cannot stall others.
	// Zero means: use the default of 64. Subgroup inbox storage is reused in
	// a relay-wide cache of at most 1024 empty queues when this is at most 256;
	// larger configured queues keep the ordinary allocation path.
	SendQueueSize int

	// MaxFanoutLag bounds how far behind the live edge a downstream
	// subscriber may fall before the relay resets its outbound subgroup
	// streams and terminates the subscription. The fanout writer measures
	// the time each forwarded object spends queued before it is written; an
	// object that waited longer than MaxFanoutLag means the subscriber has
	// been unable to keep up for that long, so it is dropped. This is a
	// latency window, not a drop count: a subscriber that loses the
	// occasional object but stays current is left alone, while one that
	// steadily falls behind is shed. Queued datagrams older than this limit
	// are dropped without terminating the subscription (§11.2).
	// Zero means: use the default of 2s.
	MaxFanoutLag time.Duration

	// MaxDropsBeforeReset is an OPTIONAL hard cap on the cumulative number of
	// objects dropped to one subscriber's overflowing send queue, after which
	// the relay resets and terminates the subscription. It is a coarse
	// backstop to [MaxFanoutLag] (e.g. to bound memory for a peer that
	// accepts a stream but never reads it); the time window is the primary
	// slow-reader signal. Zero (the default) disables the cap.
	MaxDropsBeforeReset int

	// MaxSubscriptionsPerSession bounds the number of concurrently-active
	// SUBSCRIBE requests a single session may hold (§15.1, subscription
	// amplification), counting a TRACK_STATUS while the relay forwards it
	// upstream. Excess requests are rejected with REQUEST_ERROR
	// EXCESSIVE_LOAD before any state is mutated. Zero (the default) means
	// unlimited — limits are a deployment policy the operator opts into.
	MaxSubscriptionsPerSession int

	// MaxNamespaceRequestsPerSession bounds the number of concurrently-active
	// namespace-state requests (PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE,
	// SUBSCRIBE_TRACKS) a single session may hold (§15.7.1, relay state
	// maintenance). Excess requests are rejected with REQUEST_ERROR
	// EXCESSIVE_LOAD. Zero (the default) means unlimited.
	MaxNamespaceRequestsPerSession int

	// MaxRendezvousTimeout caps how long the relay holds a SUBSCRIBE that
	// carries RENDEZVOUS_TIMEOUT for a track with no publisher, waiting for
	// one to appear (§9.20.6: "The relay MAY use a shorter timeout than
	// requested by the subscriber"). What is left of the hold is forwarded
	// on the relay's upstream SUBSCRIBEs to other relays, so the cap bounds
	// theirs too. Zero means: use the default of 30s. A negative value holds
	// none: the SUBSCRIBE is answered DOES_NOT_EXIST at once, as if
	// RENDEZVOUS_TIMEOUT were 0.
	MaxRendezvousTimeout time.Duration

	// Discovery is the cross-instance track + namespace advertisement
	// fabric. nil means "no discovery" — the relay still works as a
	// single-instance setup with no cross-relay routing. Single-process
	// tests typically leave this nil; multi-instance deployments inject
	// a [discovery.MemoryStore] (local-only) or a distributed backend
	// (NATS / Redis).
	Discovery discovery.DiscoveryStore

	// RelayAddr is the address this relay registers itself as in
	// Discovery entries. Empty for single-instance deployments
	// (Discovery still works, RelayAddr just stays empty). NATS / Redis
	// backends use this to route upstream connections to the right
	// peer.
	RelayAddr string

	// Dialer establishes an outbound transport connection to another relay
	// instance, given the RelayAddr that instance advertised in Discovery.
	// It is the outbound counterpart of [Listener]: the relay stays
	// transport-agnostic, so the caller owns TLS, ALPN ("moqt-22"), and — for
	// WebTransport — the HTTP/3 CONNECT upgrade, returning a ready
	// [session.Conn] on which the relay drives the MOQT SETUP handshake as a
	// client.
	//
	// nil (the default) disables cross-relay dialing: the relay serves only
	// from locally-connected publishers and never follows a Discovery
	// [discovery.FindNamespace] result to a remote peer. Set this together
	// with Discovery to enable on-demand cross-relay upstream SUBSCRIBE.
	//
	// The relay pools and reuses one session per RelayAddr; the Dialer is
	// invoked at most once per address while a session to it is live, and
	// again only after that session ends.
	Dialer func(ctx context.Context, relayAddr string) (session.Conn, error)

	// UpstreamFanIn optionally bounds how many remote relays a cross-relay
	// upstream SUBSCRIBE fans into for one namespace. §7.6 requires a relay to
	// subscribe to every publisher that advertised the namespace, so the zero
	// value (the default) does exactly that — full fan-in, no data loss in any
	// topology. Like the other limits on this struct, zero means "no limit," and
	// bounding is a deployment policy the operator opts into.
	//
	// A positive N is that opt-in: the pool ranks the advertising relays by
	// rendezvous (HRW) weight — a deterministic order every relay computes
	// identically — and subscribes only to the top N that dial successfully.
	// Because the ranking is identical fleet-wide, relays converge on the same
	// few upstreams per namespace, collapsing the relay-to-relay stream count
	// from a full O(n²) mesh toward a tree (N is the redundancy width: 1 is a
	// pure tree, 2 keeps one backup upstream). This is a deliberate deviation
	// from §7.6's "subscribe to all," sound only where the advertisers are
	// redundant sources of the same objects — which the relay's fanout already
	// dedups — never where different relays hold distinct objects for the track.
	//
	// Only meaningful when Dialer and Discovery are set; ignored otherwise.
	UpstreamFanIn int
}

// resolved Config defaults; kept as constants so tests can reference them
// without poking at private fields.
const (
	defaultSendQueueSize        = 64
	defaultMaxFanoutLag         = 2 * time.Second
	defaultMaxRendezvousTimeout = 30 * time.Second
)

// DefaultMaxFilterRanges is the MAX_FILTER_RANGES (§9.1.6) budget a relay
// advertises when [Config.MaxFilterRanges] is left at zero.
//
// Sixteen ranges across all of a request's Range Filters. The uses this exists
// for are small — a SUBGROUP_FILTER naming one layer or a contiguous band of
// them is one range, an OBJECTID_FILTER picking a group's base-layer ID range
// is another — so sixteen is several such filters at once and still bounds the
// per-object matching work to something a fanout can afford. It is a budget
// against a peer asking for arbitrarily many bands, not a working limit.
const DefaultMaxFilterRanges = 16

// resolveMaxFilterRanges maps [Config.MaxFilterRanges] onto the value
// advertised in SETUP: zero takes the default, negative prohibits Range
// Filters, positive is taken as given.
func resolveMaxFilterRanges(configured int) uint64 {
	switch {
	case configured == 0:
		return DefaultMaxFilterRanges
	case configured < 0:
		return 0
	default:
		return uint64(configured)
	}
}

// Relay is a single MOQT relay instance. It owns one Listener, accepts
// session.Conn values from it, drives the MOQT SETUP handshake, and dispatches
// each established Session to a handler goroutine.
//
// A Relay is created with New and started with Start. Start blocks until the
// context is cancelled or Stop is called. Stop is safe to call concurrently
// with Start and may be invoked at most once meaningfully — subsequent calls
// are no-ops.
type Relay struct {
	listener Listener
	cfg      Config
	log      *slog.Logger

	// tracks and names are the relay-wide registries shared across every
	// session handler.
	tracks *registry.TrackRegistry
	names  *registry.NamespaceRegistry

	// fetch rendezvouses upstream FETCH response streams (dispatched by the
	// upstream session's data loop) with the downstream handler that issued
	// the FETCH. Shared across every session handler.
	fetch *registry.FetchRouter

	// statusRounds shares forwarded TRACK_STATUS rounds across every
	// session handler; see [sessionHandler.forwardTrackStatus].
	statusRounds    *trackStatusRounds
	subgroupInboxes *subgroupInboxPool

	// upstreams dials and pools relay-to-relay sessions for Discovery-driven
	// cross-relay upstream SUBSCRIBE. nil when Config.Dialer is unset (the
	// single-instance case); session handlers treat a nil pool as "no
	// cross-relay routing available".
	upstreams *upstreamPool

	// watchWG tracks the optional Discovery WatchNamespaces consumer
	// goroutine started in Start, so Stop joins it before returning.
	watchWG sync.WaitGroup

	// sessions tracks every Session that has completed SETUP and not yet
	// been torn down. Stop iterates it under sessionsMu to broadcast GOAWAY
	// and to wait for drain. stopCtx, Stop's ctx, is set (under sessionsMu, by
	// beginShutdown) when Stop snapshots the set; addSession reads it under the
	// same lock to decide whether a newly-registered session is a straggler
	// Stop's snapshot missed, and bounds that straggler's drain by it.
	sessionsMu sync.Mutex
	sessions   map[*session.Session]struct{}
	stopCtx    context.Context

	// pauser pauses unwatched PUBLISH-fed tracks
	// ([Config.PauseUnwatchedPublishes]); nil when off.
	pauser *unwatchedPauser

	// stopOnce guards Stop so the second caller short-circuits. stopCh is
	// closed by Stop to signal the accept loop to exit and to release any
	// per-session handlers blocked waiting on shutdown.
	stopOnce sync.Once
	stopCh   chan struct{}

	// handlers tracks per-session handler goroutines so Stop can wait for
	// them to finish before returning.
	handlers sync.WaitGroup
}

// New constructs a Relay backed by listener and configured by cfg. listener
// must be non-nil; New panics otherwise, because a relay without a transport
// source is never useful and the misconfiguration would otherwise surface as
// a confusing nil-pointer panic deep inside Start.
func New(listener Listener, cfg Config) *Relay {
	if listener == nil {
		panic("relay.New: listener is required")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	if cfg.Authorizer == nil {
		cfg.Authorizer = AllowAllAuthorizer{}
	}
	if cfg.Metrics == nil {
		cfg.Metrics = NopMetrics{}
	}
	if cfg.SendQueueSize <= 0 {
		cfg.SendQueueSize = defaultSendQueueSize
	}
	if cfg.MaxFanoutLag <= 0 {
		cfg.MaxFanoutLag = defaultMaxFanoutLag
	}
	if cfg.MaxRendezvousTimeout == 0 {
		cfg.MaxRendezvousTimeout = defaultMaxRendezvousTimeout
	}
	// Prepended, so it is the SETUP budget unless the caller states one — and
	// stated twice it is advertised twice, which is why [Config.MaxFilterRanges]
	// is the way to change it rather than another WithMaxFilterRanges here.
	knownMandatory := make(map[message.PropertyType]struct{}, len(cfg.KnownMandatoryTrackProperties))
	for _, t := range cfg.KnownMandatoryTrackProperties {
		knownMandatory[t] = struct{}{}
	}
	cfg.SessionOptions = append(
		[]session.Option{
			session.WithMaxFilterRanges(resolveMaxFilterRanges(cfg.MaxFilterRanges)),
			session.WithKnownMandatoryTrackProperties(knownMandatory),
		},
		cfg.SessionOptions...,
	)
	// MaxDropsBeforeReset is an opt-in hard cap: 0 means "disabled", so no
	// default is applied.
	if cfg.MaxCacheSize <= 0 {
		cfg.MaxCacheSize = registry.DefaultCacheMaxSize
	}
	if cfg.MaxCacheDuration <= 0 {
		cfg.MaxCacheDuration = registry.DefaultCacheMaxDuration
	}
	trackOpts := []registry.TrackRegistryOption{
		registry.WithCacheConfig(cfg.MaxCacheSize, cfg.MaxCacheDuration),
		registry.WithTrackRegistryLogger(log),
	}
	if cfg.CacheTTLPolicy != nil {
		trackOpts = append(trackOpts, registry.WithCacheTTLPolicy(registry.CacheTTLPolicy(cfg.CacheTTLPolicy)))
	}
	var nameOpts []registry.NamespaceRegistryOption
	nameOpts = append(nameOpts, registry.WithNamespaceRegistryLogger(log))
	if cfg.Discovery != nil {
		trackOpts = append(trackOpts, registry.WithTrackDiscovery(cfg.Discovery, cfg.RelayAddr))
		nameOpts = append(nameOpts, registry.WithNamespaceDiscovery(cfg.Discovery, cfg.RelayAddr))
	}

	r := &Relay{
		listener:        listener,
		cfg:             cfg,
		log:             log.With("component", "relay"),
		tracks:          registry.NewTrackRegistry(trackOpts...),
		names:           registry.NewNamespaceRegistry(nameOpts...),
		fetch:           registry.NewFetchRouter(),
		statusRounds:    newTrackStatusRounds(),
		subgroupInboxes: newSubgroupInboxPool(cfg.SendQueueSize),
		sessions:        make(map[*session.Session]struct{}),
		stopCh:          make(chan struct{}),
	}
	if cfg.PauseUnwatchedPublishes > 0 {
		r.pauser = &unwatchedPauser{delay: cfg.PauseUnwatchedPublishes, stop: r.stopCh, run: r.handlers.Go}
	}

	// When a Dialer is configured, the relay can follow Discovery
	// FindNamespace results to a remote peer. The pool dials and reuses one
	// session per RelayAddr and runs the relay's normal per-session loops on
	// each dialled session (via serveSession) so its inbound data streams fan
	// out and its FETCH responses route through the fetch router exactly as an
	// accepted session's do.
	if cfg.Dialer != nil {
		// Cross-relay routing keys on RelayAddr: it identifies this instance in
		// Discovery (so peers can dial it) and is the self-exclusion key that
		// keeps the relay from dialing or reflecting its own advertisements. An
		// empty RelayAddr breaks both — every Discovery entry looks unaddressable
		// / "ours", so FindNamespace dials nothing and the namespace watcher
		// reflects nothing. Warn loudly rather than fail silently.
		if cfg.RelayAddr == "" {
			r.log.Warn("relay: Config.Dialer is set but Config.RelayAddr is empty; " +
				"cross-relay routing is disabled (Discovery entries are indistinguishable " +
				"from this relay's own and the relay is unaddressable). Set a unique RelayAddr.")
		}
		r.upstreams = newUpstreamPool(upstreamPoolConfig{
			dialer:       cfg.Dialer,
			discovery:    cfg.Discovery,
			relayAddr:    cfg.RelayAddr,
			sessionOpts:  cfg.SessionOptions,
			upstreamOpts: cfg.UpstreamSessionOptions,
			log:          r.log,
			metrics:      cfg.Metrics,
			serveSession: r.serveUpstreamSession,
			fanIn:        cfg.UpstreamFanIn,
		})
	}

	return r
}

// serveUpstreamSession starts the relay's per-session loops on a dialled
// upstream session in a tracked goroutine and invokes onClose when the session
// ends. It mirrors the accept-path bookkeeping ([Relay.handleConn]): the
// handler goroutine is registered with r.handlers so [Relay.Stop] joins it.
// The pool resolves upstreams from a session handler, itself on r.handlers,
// so this Add never starts from zero and cannot race Stop's handlers.Wait.
// Called only by the upstream pool.
func (r *Relay) serveUpstreamSession(sess *session.Session, addr string, onClose func()) {
	r.tracks.OpenSession(sess, registry.SessionRole{PeerRelay: true, RelayAddr: addr})
	r.handlers.Go(func() {
		defer onClose()
		r.serveSession(r.upstreams.baseCtx, sess, LegUpstream, r.cfg.Authorizer)
	})
}

// Addr returns the address the underlying Listener is bound to. Convenience
// wrapper; useful for tests that need to dial back into the relay.
func (r *Relay) Addr() net.Addr { return r.listener.Addr() }

// Authorizer returns the authorization hook the relay is currently using.
// Guaranteed non-nil after [New]: a nil [Config.Authorizer] is replaced with
// [AllowAllAuthorizer]. Primarily useful for tests; production code injects
// its policy through Config.
func (r *Relay) Authorizer() Authorizer { return r.cfg.Authorizer }

// Run serves the relay until ctx is cancelled or the Listener fails fatally,
// then performs the full §9.2 graceful shutdown — GOAWAY, [Config.GoawayTimeout]
// grace period, force-close — and returns only once that drain has finished. It
// returns [Relay.Start]'s error. This is the entry point a binary driven by
// [os/signal.NotifyContext] wants; Start and Stop remain available for callers
// that need to drive the phases themselves.
//
// ctx is the shutdown *trigger*, not the lifetime of the sessions. Run
// deliberately does not hand ctx to Start, because Start propagates its ctx down
// to every per-session handler: a signal-cancelled ctx would tear the sessions
// down underneath the drain and their peers would never see the GOAWAY. Sessions
// run under an internal context that outlives ctx and is unwound by Stop.
//
// shutdownTimeout caps the GOAWAY grace period: once it elapses Stop stops
// waiting for peers to migrate and force-closes whatever is left, even if
// [Config.GoawayTimeout] has not elapsed. Zero lets the grace period run to
// Config.GoawayTimeout. It does not bound the join of in-flight handlers that
// follows, so a wedged handler can still delay the return.
func (r *Relay) Run(ctx context.Context, shutdownTimeout time.Duration) error {
	// Trigger the drain on ctx without letting ctx reach the sessions.
	// AfterFunc's stop is deferred so a signal arriving after Run has already
	// returned cannot kick off a second drain.
	stopTrigger := context.AfterFunc(ctx, func() { r.shutdown(shutdownTimeout) })
	defer stopTrigger()

	// WithoutCancel keeps ctx's values (logging scope, tracing) while dropping
	// its cancellation. Nothing cancels this context: Start returns when Stop
	// closes the listener, and the sessions it parents are unwound by Stop's
	// force-close.
	err := r.Start(context.WithoutCancel(ctx))

	// Start returns as soon as Stop closes the listener, so the drain the
	// trigger started is normally still in flight. Join it: returning here would let the
	// caller exit the process mid-GOAWAY. Stop is idempotent and a second call
	// blocks until the first completes, which also covers the path where Start
	// failed on its own and no shutdown has begun yet.
	r.shutdown(shutdownTimeout)
	return err
}

// shutdown runs [Relay.Stop] under an optional timeout, logging a failure. The
// error is not propagated: it reports trouble closing the listener, which says
// nothing useful about why the relay is shutting down.
func (r *Relay) shutdown(timeout time.Duration) {
	ctx := context.Background()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	if err := r.Stop(ctx); err != nil {
		r.log.LogAttrs(ctx, slog.LevelError, "relay stop failed", slog.String("err", err.Error()))
	}
}

// Start runs the relay accept loop until ctx is cancelled, Stop is called, or
// the Listener returns a fatal error. The returned error reports the cause:
//
//   - nil when shutdown was initiated cleanly via ctx cancellation or Stop.
//   - the Listener's Accept error otherwise.
//
// ctx is also the parent context of every accepted session's handler loops, so
// cancelling it terminates live sessions immediately — without GOAWAY. Do not
// wire a signal context straight into Start; use [Relay.Run], which separates
// the shutdown trigger from the sessions' lifetime.
//
// Start is intended to be called exactly once per Relay. Calling it twice
// concurrently is undefined.
func (r *Relay) Start(ctx context.Context) error {
	r.log.LogAttrs(ctx, slog.LevelInfo, "relay accept loop starting",
		slog.Any("addr", r.listener.Addr()))

	// Tie ctx to stopCh so a Stop call from another goroutine unblocks
	// Accept the same way a cancelled context would.
	acceptCtx, cancelAccept := context.WithCancel(ctx)
	defer cancelAccept()
	go func() {
		select {
		case <-r.stopCh:
			cancelAccept()
		case <-acceptCtx.Done():
		}
	}()

	// Consume Discovery namespace events: forward namespaces advertised by
	// *other* relays to this relay's local SUBSCRIBE_NAMESPACE holders, so a
	// downstream subscriber learns about a namespace served elsewhere and can
	// then SUBSCRIBE (which the on-demand cross-relay path resolves via
	// FindNamespace). acceptCtx is cancelled by Stop (stopCh) or ctx, so the
	// watcher unwinds with the accept loop. Skipped without Discovery.
	if r.cfg.Discovery != nil {
		r.goTracked(&r.watchWG, func() {
			r.runNamespaceWatch(acceptCtx)
		})
	}

	for {
		conn, err := r.listener.Accept(acceptCtx)
		if err != nil {
			// Shutdown paths look like context cancellation or
			// net.ErrClosed; surface them as a clean nil so callers
			// can distinguish "I asked to stop" from real listener
			// failures.
			if isShutdownErr(err) || acceptCtx.Err() != nil {
				r.log.LogAttrs(ctx, slog.LevelInfo, "relay accept loop stopped")
				return nil
			}
			r.log.LogAttrs(ctx, slog.LevelError, "relay listener accept failed",
				slog.String("err", err.Error()))
			return fmt.Errorf("relay: listener accept: %w", err)
		}

		if !r.goTracked(&r.handlers, func() { r.handleConn(ctx, conn) }) {
			_ = conn.CloseWithError(0, "relay: stopped")
		}
	}
}

// goTracked runs f on wg unless Stop has begun its drain, and reports
// whether it did. It adds under sessionsMu, where beginShutdown marks the
// drain, so an Add from zero happens before Stop's Wait on wg, as
// sync.WaitGroup requires, or not at all.
func (r *Relay) goTracked(wg *sync.WaitGroup, f func()) bool {
	r.sessionsMu.Lock()
	defer r.sessionsMu.Unlock()
	if r.stopCtx != nil {
		return false
	}
	wg.Go(f)
	return true
}

// Connect returns a session of this relay's own process: the client end of
// an in-process connection ([memconn]) whose server end the relay serves as
// it serves an accepted one, as [LegInProcess] and with every request
// authorized (it is the relay's program asking, not a peer). Its program
// publishes on it what it would have its relay originate, which every
// subscriber then reaches as it reaches a peer's track (PUBLISH, its cache,
// its fanout), or subscribes on it to what the relay carries. opts are the
// client's session options; ctx bounds the session, which also ends with
// the relay's Stop (its GOAWAY, then its close).
func (r *Relay) Connect(ctx context.Context, opts ...session.Option) (*session.Session, error) {
	select {
	case <-r.stopCh:
		return nil, errors.New("relay: stopped")
	default:
	}
	client, server := memconn.Pair(0)
	served := r.goTracked(&r.handlers, func() {
		sess, err := session.Server(ctx, server, r.cfg.SessionOptions...)
		if err != nil {
			r.log.LogAttrs(ctx, slog.LevelWarn, "relay in-process SETUP failed", slog.String("err", err.Error()))
			return
		}
		closeSess := func() { _ = sess.Close(moqt.SessionNoError, "relay: stopped") }
		stop := context.AfterFunc(ctx, closeSess)
		r.serveSession(ctx, sess, LegInProcess, AllowAllAuthorizer{})
		stop()
		closeSess()
	})
	if !served {
		_ = client.CloseWithError(0, "")
		_ = server.CloseWithError(0, "")
		return nil, errors.New("relay: stopped")
	}
	sess, err := session.Client(ctx, client, opts...)
	if err != nil {
		_ = client.CloseWithError(0, "")
		return nil, fmt.Errorf("relay: in-process session: %w", err)
	}
	return sess, nil
}

// handleConn performs the MOQT SETUP handshake on conn and, on success, runs
// the per-session handler loops. SETUP failures close the underlying conn and
// log the cause; they do not propagate up to Start because one bad client
// must not take the relay down.
//
// This method owns the lifecycle: register the Session, run the
// per-session request / data / datagram loops, and unregister on exit.
func (r *Relay) handleConn(ctx context.Context, conn session.Conn) {
	// A SETUP still awaited as Stop begins gets the grace a session does,
	// GoawayTimeout, and no more: a peer that keeps its connection alive and
	// never sends one would hold Stop's join of the handlers for good. One
	// that comes within it makes a straggler, which addSession drains.
	setupCtx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-r.stopCh:
		case <-setupCtx.Done():
			return
		}
		grace := time.NewTimer(r.cfg.GoawayTimeout)
		defer grace.Stop()
		select {
		case <-grace.C:
			cancel()
		case <-setupCtx.Done():
		}
	}()
	sess, err := session.Server(setupCtx, conn, r.cfg.SessionOptions...)
	cancel()
	if err != nil {
		r.log.LogAttrs(ctx, slog.LevelWarn, "relay SETUP failed",
			slog.String("err", err.Error()))
		// session.Server already closed conn on failure; nothing more
		// to do here.
		return
	}

	// Start documents cancelling its ctx as terminating live sessions, and a
	// handler ending does not close its session: left open, a relay-scoped
	// reader on one of its request streams, and with it Stop, would wait on
	// it. NO_ERROR (§12.2): no GOAWAY was sent, so none ran out.
	closeSess := func() { _ = sess.Close(moqt.SessionNoError, "relay: stopped") }
	stop := context.AfterFunc(ctx, closeSess)
	r.serveSession(ctx, sess, LegLocal, r.cfg.Authorizer)
	// The handler can end on ctx before AfterFunc has run closeSess, and stop
	// then keeps it from running at all.
	stop()
	if ctx.Err() != nil {
		closeSess()
	}
}

// serveSession runs the per-session lifecycle for a Session that has already
// completed SETUP — whether accepted inbound by [Relay.handleConn] or dialled
// outbound by the [upstreamPool]. It registers the session, watches for Stop /
// GOAWAY, runs the per-session protocol loops, and sweeps the registries on
// exit. It blocks until the session ends.
//
// Both directions share this body so a dialled upstream relay session behaves
// identically to an accepted one: it lands in r.sessions (covered by Stop's
// GOAWAY/drain) and its handler fans out inbound data + routes FETCH responses.
// The only difference is the SETUP role (Server vs Client), handled by the
// caller before calling this — and leg, which records that difference for
// [Metrics] so cross-relay traffic is separable from client traffic.
func (r *Relay) serveSession(ctx context.Context, sess *session.Session, leg Leg, auth Authorizer) {
	r.addSession(sess, leg)
	defer func() {
		r.removeSession(sess, leg)
		// Belt-and-suspenders: per-request handlers unregister themselves on
		// clean shutdown, but a handler that raced past Stop or wedged could
		// leave dangling refs. Sweep both registries so the post-condition
		// "serveSession returned ⇒ no registry entry references sess" holds.
		r.tracks.RemoveSession(sess)
		r.names.RemoveSession(sess)
	}()

	// Shutdown drain is owned elsewhere: Stop runs the GOAWAY / grace / close
	// lifecycle for every session in the snapshot it takes under sessionsMu,
	// and addSession runs it for any straggler that registered after that
	// snapshot (see addSession). serveSession itself does not watch for Stop.

	handler := newSessionHandler(
		sess, r.log, r.tracks, r.names,
		auth, r.cfg.Metrics, leg, r.fetch, r.statusRounds, r.upstreams,
		r.cfg.Discovery, r.cfg.RelayAddr,
		r.cfg.SendQueueSize, r.cfg.MaxDropsBeforeReset, r.cfg.MaxFanoutLag,
		r.subgroupInboxes,
		r.cfg.MaxSubscriptionsPerSession, r.cfg.MaxNamespaceRequestsPerSession,
		max(r.cfg.MaxRendezvousTimeout, 0),
		r.handlers.Go,
		r.pauser,
	)
	handler.peerRelay = leg == LegUpstream || leg == LegLocal && r.cfg.PeerRelay != nil && r.cfg.PeerRelay(sess)
	if leg != LegUpstream {
		role := registry.SessionRole{InProcess: leg == LegInProcess, PeerRelay: handler.peerRelay}
		if role.PeerRelay && r.cfg.ReportedRelay != nil {
			role.ReportedRelay = r.cfg.ReportedRelay(sess)
		}
		r.tracks.OpenSession(sess, role)
	}
	if err := handler.run(ctx); err != nil {
		r.log.LogAttrs(ctx, slog.LevelDebug, "relay session handler returned",
			slog.String("err", err.Error()))
	}
}

// Stop initiates graceful shutdown.
// Stop is idempotent. Concurrent calls share the same shutdown sequence: only
// the first call performs work, and later calls block until it has finished, so
// a caller can use a second Stop to join a drain another goroutine started.
func (r *Relay) Stop(ctx context.Context) error {
	var firstErr error
	r.stopOnce.Do(func() {
		r.log.LogAttrs(ctx, slog.LevelInfo, "relay stopping")
		close(r.stopCh)

		// 1. Withdraw from Discovery first, before anything else: a peer that
		//    resolves this relay via FindTrack / FindNamespace after step 2 has
		//    closed the listener would dial a dead endpoint. Doing it ahead of
		//    the listener close leaves only the harmless inverse window
		//    (unadvertised but still accepting). Withdraw leaves the store
		//    usable, so the rest of the drain can still resolve *other* relays.
		//    Bounded by discoveryWithdrawTimeout as well as ctx: Stop may be
		//    called with a deadline-free context, and an unreachable backend
		//    must not hold the listener close and every GOAWAY behind it.
		if r.cfg.Discovery != nil {
			wctx, cancelWithdraw := context.WithTimeout(ctx, discoveryWithdrawTimeout)
			err := r.cfg.Discovery.Withdraw(wctx, r.cfg.RelayAddr)
			cancelWithdraw()
			if err != nil {
				// Not promoted to firstErr: the advertisements also expire on
				// their own once the backend's liveness TTL lapses, so a failed
				// withdrawal delays peer convergence but does not fail shutdown.
				r.log.LogAttrs(ctx, slog.LevelWarn, "relay discovery withdrawal failed",
					slog.String("err", err.Error()))
			} else {
				r.log.LogAttrs(ctx, slog.LevelInfo, "relay withdrawn from discovery")
			}
		}

		// 2. Close the listener; this unblocks the Accept loop. Block new
		//    upstream dials too — starting a cross-relay subscription while
		//    draining is pointless — but leave the established upstream sessions
		//    running: dropping them is "unsubscribing from upstream publishers",
		//    which §6.6.1 puts after the downstream GOAWAY (step 6). They are in
		//    the snapshot below, so they get GOAWAY'd / force-closed like
		//    accepted ones.
		if err := r.listener.Close(); err != nil && !isShutdownErr(err) {
			firstErr = fmt.Errorf("relay: listener close: %w", err)
		}
		if r.upstreams != nil {
			r.upstreams.stopDialing()
		}

		// 3. Mark shutdown in progress and snapshot the session set in one
		//    atomic step, so we can iterate without holding the lock while
		//    doing potentially-blocking session work. The atomicity partitions
		//    sessions cleanly: every session is either in this snapshot (its
		//    drain is owned by steps 4–7 below) or registered later (it observes
		//    stopCtx in addSession and owns its own drain) — never both.
		sessions := r.beginShutdown(ctx)

		// 4. Send GOAWAY to each session if a grace period is set. A
		//    zero timeout means "don't bother with GOAWAY"; close
		//    everything immediately. A relay-to-relay deployment may
		//    want to include a New Session URI here — extend
		//    SessionOptions or Config when that arrives.
		goawaySent := make(map[*session.Session]bool, len(sessions))
		if r.cfg.GoawayTimeout > 0 {
			for _, sess := range sessions {
				if err := sess.SendGoaway(r.cfg.GoawayTimeout, ""); err != nil {
					// A session that has already sent GOAWAY
					// or is closed is fine to skip.
					r.log.LogAttrs(ctx, slog.LevelDebug, "relay GOAWAY send skipped",
						slog.String("err", err.Error()))
					continue
				}
				goawaySent[sess] = true
			}
		}

		// 5. Wait up to GoawayTimeout for sessions to drain. Whichever
		//    finishes first — drain or timeout — wins.
		drained := make(chan struct{})
		go func() {
			for _, sess := range sessions {
				<-sess.Done()
			}
			close(drained)
		}()

		timedOut := false
		select {
		case <-drained:
		case <-time.After(r.cfg.GoawayTimeout):
			timedOut = true
			r.log.LogAttrs(ctx, slog.LevelWarn, "relay GOAWAY drain timed out, force-closing sessions")
		case <-ctx.Done():
			r.log.LogAttrs(ctx, slog.LevelWarn, "relay Stop ctx cancelled, force-closing sessions")
		}

		// 6. Now that every downstream subscriber has had its GOAWAY and the
		//    grace period is over, unsubscribe from upstream publishers by
		//    cancelling the pool's base context. §6.6.1: "When the server is a
		//    subscriber, it SHOULD send a GOAWAY message to downstream
		//    subscribers prior to unsubscribing from upstream publishers."
		if r.upstreams != nil {
			r.upstreams.close()
		}
		// Forwarded TRACK_STATUS rounds are upstream work too: cut short
		// here, joined by handlers.Wait below.
		r.statusRounds.end()

		// 7. Force-close anything still standing, with GOAWAY_TIMEOUT
		//    only where it is true: "the peer took too long to close the
		//    session in response to a GOAWAY" (§12.2). A session sent no
		//    GOAWAY, or cut short by ctx, is closed with NO_ERROR. Closing
		//    an already-closed session is a no-op via Session's internal
		//    closeOnce.
		for _, sess := range sessions {
			_ = sess.Close(shutdownCloseCode(goawaySent[sess] && timedOut), "relay shutdown")
		}

		// 8. Wait for all handler goroutines to exit. This is
		//    important: returning while handlers are still running
		//    would race with anything the caller does next (e.g.
		//    closing a test's fake transport).
		r.handlers.Wait()

		// 9. Join the Discovery namespace watcher (if started). acceptCtx
		//    was cancelled via stopCh above, so it is already unwinding.
		r.watchWG.Wait()
		r.log.LogAttrs(ctx, slog.LevelInfo, "relay stopped")
	})
	return firstErr
}

func (r *Relay) addSession(s *session.Session, leg Leg) {
	r.sessionsMu.Lock()
	r.sessions[s] = struct{}{}
	stopCtx := r.stopCtx
	r.sessionsMu.Unlock()
	r.cfg.Metrics.SessionOpened(leg)

	// Straggler cover: if shutdown was already in progress when we registered,
	// Stop's snapshot — taken under sessionsMu together with stopCtx (see
	// beginShutdown) — does NOT include this session, so Stop will neither
	// GOAWAY nor close it. Own that lifecycle here. When shutdown began after
	// we registered, stopCtx is nil and Stop's snapshot covers us;
	// exactly one owner either way. The drain runs under r.handlers so Stop's
	// handlers.Wait joins it (safe: this runs inside serveSession, itself a
	// tracked handler, so the WaitGroup counter is already non-zero).
	if stopCtx != nil {
		r.handlers.Go(func() { r.drainStraggler(stopCtx, s) })
	}
}

// drainStraggler runs the GOAWAY grace + force-close lifecycle for a single
// session that registered after Stop snapshotted the live-session set, so
// Stop's bulk drain (Stop steps 4–7) does not cover it. It mirrors that bulk
// drain for one session: GOAWAY, wait for the peer to drain or the grace period
// to elapse, or Stop's ctx to end, then force-close. Spawned by addSession only
// during shutdown.
func (r *Relay) drainStraggler(stopCtx context.Context, s *session.Session) {
	goawayExpired := false
	if r.cfg.GoawayTimeout > 0 {
		sent := s.SendGoaway(r.cfg.GoawayTimeout, "") == nil
		timer := time.NewTimer(r.cfg.GoawayTimeout)
		defer timer.Stop()
		select {
		case <-timer.C:
			goawayExpired = sent
		case <-s.Done():
			return // peer drained within the grace period
		case <-stopCtx.Done():
			// Cut short, as Stop's bulk drain is: the grace period did not
			// run out, so NO_ERROR (§12.2).
		}
	}
	_ = s.Close(shutdownCloseCode(goawayExpired), "relay shutdown")
}

// shutdownCloseCode is the code a shutdown force-closes a session with:
// GOAWAY_TIMEOUT when the relay sent it a GOAWAY and the grace period ran out
// (§12.2), NO_ERROR otherwise.
func shutdownCloseCode(goawayExpired bool) moqt.SessionErrorCode {
	if goawayExpired {
		return moqt.SessionGoawayTimeout
	}
	return moqt.SessionNoError
}

func (r *Relay) removeSession(s *session.Session, leg Leg) {
	r.sessionsMu.Lock()
	delete(r.sessions, s)
	r.sessionsMu.Unlock()
	r.cfg.Metrics.SessionClosed(leg)
}

// beginShutdown marks the relay as shutting down and returns a snapshot of the
// currently-registered sessions, atomically under sessionsMu. The atomicity is
// what lets addSession partition sessions into exactly two non-overlapping
// groups: those in the returned snapshot (drained by Stop) and those registered
// afterward (which see stopCtx and drain themselves via drainStraggler, bounded
// by ctx, Stop's).
func (r *Relay) beginShutdown(ctx context.Context) []*session.Session {
	r.sessionsMu.Lock()
	defer r.sessionsMu.Unlock()
	r.stopCtx = ctx
	out := make([]*session.Session, 0, len(r.sessions))
	for s := range r.sessions {
		out = append(out, s)
	}
	return out
}

// isShutdownErr reports whether err is one of the "the world is going away"
// signals that should be treated as a clean shutdown rather than a failure:
// net.ErrClosed, context.Canceled, or context.DeadlineExceeded (transports
// surface one of these when the conn/listener is closed under a loop).
func isShutdownErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, net.ErrClosed) {
		return true
	}
	if errors.Is(err, context.Canceled) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	return false
}
