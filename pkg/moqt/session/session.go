// Package session implements the MoQT session layer: SETUP handshake, control
// stream multiplexing, request-ID allocation, and graceful termination via
// GOAWAY (§6.3, §6.6, §9.1, §9.2 of draft-ietf-moq-transport-22).
//
// The package does not depend on a specific transport. It operates against the
// Conn interface, which any QUIC-like transport can satisfy.
package session

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/uri"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
)

// role identifies whether this endpoint initiated (client) or accepted
// (server) the underlying QUIC connection. role determines Request ID parity
// per §6.4.2.1: client IDs are even, server IDs are odd. The type is unexported
// because callers select a role by calling Client or Server rather than
// passing a value.
type role uint8

const (
	roleClient role = iota
	roleServer
)

// Session represents one MoQT session over a Conn after the SETUP handshake
// has completed. The Session owns the control-stream goroutines until Close
// is called.
type Session struct {
	conn Conn
	role role

	sendCtrl SendStream
	recvCtrl ReceiveStream

	peerOptions []wire.KVPair

	// earlyData holds data streams that arrived before the peer's control
	// stream (§6.3); see acceptControlStream.
	earlyMu   sync.Mutex
	earlyData []ReceiveStream

	// See [Session.SetupTokenAliases] and [Session.SetupTokens]. Written once
	// during open.
	setupTokenAliases []uint64
	setupTokens       []ResolvedToken

	// Outgoing Request ID allocator: client starts at 0 (even), server at 1
	// (odd); each AllocRequestID advances by 2 (§6.4.2.1).
	nextRequestID atomic.Uint64

	// Outgoing Track Alias allocator. §3.1.3: aliases are scoped to the
	// publisher → subscriber direction of one session, so each end keeps an
	// independent counter for tracks it advertises to the peer. The first
	// allocation is 1, not 0: AllocOutboundTrackAlias reserves 0 as the
	// "unset, auto-allocate" sentinel used by Publish/OpenPublish/Reply (see
	// AllocOutboundTrackAlias). The spec does not constrain parity the way it
	// does for Request IDs.
	nextOutboundTrackAlias atomic.Uint64

	// Serialized writes onto the control stream. Producers send through
	// sendControl; the controlSendLoop drains and writes.
	controlOut chan message.Message

	mu             sync.Mutex
	goawayReceived *message.Goaway
	goawaySent     bool
	// goawayCh is closed when goawayReceived transitions from nil to set.
	goawayCh chan struct{}
	// goawayHandler is the optional callback registered via OnGoaway. It is
	// invoked exactly once, in its own goroutine, when the first GOAWAY
	// arrives from the peer. goawayFired guards the at-most-once invocation
	// across the handleGoaway and OnGoaway paths. Both are protected by mu.
	goawayHandler func(*message.Goaway)
	goawayFired   bool

	// Inbound Request ID tracking (§6.4.2.1). Protected by mu.
	// peerRequestIDSeen is false until the first inbound Request ID arrives;
	// peerRequestIDMax is the high-water mark. The peer allocates IDs in +2
	// increments, but requests ride separate QUIC streams and can be
	// DELIVERED out of order, so an ID below the mark is not automatically a
	// duplicate: peerRequestIDGaps holds the not-yet-seen IDs below the mark
	// (bounded by maxTrackedRequestIDGaps) that a late-delivered request may
	// still legitimately claim. See [Session.CheckPeerRequestID].
	peerRequestIDSeen bool
	peerRequestIDMax  uint64
	peerRequestIDGaps map[uint64]struct{}

	// Inbound Track Alias → track mapping (§3.1.3). Protected by mu.
	// Populated via RegisterInboundTrack when the peer assigns an alias
	// (SUBSCRIBE_OK or PUBLISH). A duplicate alias for a different track is
	// a DUPLICATE_TRACK_ALIAS session error.
	inboundAliases map[uint64]InboundTrack

	// inboundAliasRefs counts the registrations of each alias, 0 for one
	// only held. Protected by mu.
	inboundAliasRefs map[uint64]int

	// inboundAliasHolds counts the holds of each alias's binding (see
	// [Session.HoldInboundTrackAlias]), and lastBinding numbers the bindings.
	// Protected by mu.
	inboundAliasHolds map[uint64]int
	lastBinding       uint64

	// aliasRegistered is closed and replaced each time a new alias is bound,
	// waking awaitInboundTrack. Protected by mu.
	aliasRegistered chan struct{}

	// knownMandatoryTrackProperties is the set of Mandatory Track Property
	// types (range 0x4000–0x7FFF) this endpoint supports. Configured via
	// WithKnownMandatoryTrackProperties. nil means none are known.
	knownMandatoryTrackProperties map[message.PropertyType]struct{}

	// tokenCache is the inbound authorization-token alias cache (§8.9).
	// AcceptRequest drives Register / Delete / Resolve on it from the
	// AUTHORIZATION_TOKEN parameters of each inbound request. Always non-nil
	// (sized 0 when MAX_AUTH_TOKEN_CACHE_SIZE was not negotiated, which
	// prohibits aliasing per §9.1.3). The cache has its own internal
	// mutex; it is not protected by mu.
	tokenCache *TokenCache

	// tokenVerifier is the optional application policy consulted for each
	// resolved token. nil disables verification. Set once at construction
	// via WithTokenVerifier; never mutated, so no lock is required.
	tokenVerifier TokenVerifier

	// maxRequestUpdates is the per-request-stream limit on unacknowledged
	// inbound REQUEST_UPDATEs we advertised via MAX_REQUEST_UPDATES
	// (§9.1.7). 0 means unlimited. Set once at construction via
	// WithMaxRequestUpdates; read by NewRequestUpdateLimiter, so no lock.
	maxRequestUpdates uint64

	// maxFilterRanges is the total Range Filter range budget we advertised via
	// MAX_FILTER_RANGES (§9.1.6). 0 prohibits Range Filters. Set once at
	// construction via WithMaxFilterRanges; read via MaxFilterRanges(), no lock.
	maxFilterRanges uint64

	closeOnce sync.Once
	// closeErr holds the *ClosedError cause; atomic because Err may
	// be called at any time, not only after Done fires.
	closeErr atomic.Pointer[ClosedError]
	// done is closed when the session terminates for any reason.
	done chan struct{}
}

// Client performs the SETUP handshake from the client side (the initiator of
// the underlying QUIC connection) and returns a ready Session. Request IDs on
// this side are even (§6.4.2.1). If the handshake fails, conn is closed and the
// error is returned. On success the caller owns the Session and must Close it.
func Client(ctx context.Context, conn Conn, opts ...Option) (*Session, error) {
	return open(ctx, conn, opts, roleClient)
}

// Server performs the SETUP handshake from the server side (the acceptor of
// the underlying QUIC connection) and returns a ready Session. Request IDs on
// this side are odd (§6.4.2.1). Errors and ownership match Client.
func Server(ctx context.Context, conn Conn, opts ...Option) (*Session, error) {
	return open(ctx, conn, opts, roleServer)
}

func open(ctx context.Context, conn Conn, opts []Option, r role) (*Session, error) {
	var cfg config
	for _, o := range opts {
		o(&cfg)
	}

	s := &Session{
		conn: conn,
		role: r,
		// Control-stream traffic is sparse (only GOAWAY after SETUP per §9
		// table 5, and at most one outbound GOAWAY per session). A buffer of
		// 1 lets a sender hand off while the previous frame is being written
		// to the transport; anything larger just delays backpressure.
		controlOut:                    make(chan message.Message, 1),
		goawayCh:                      make(chan struct{}),
		done:                          make(chan struct{}),
		inboundAliases:                make(map[uint64]InboundTrack),
		inboundAliasRefs:              make(map[uint64]int),
		inboundAliasHolds:             make(map[uint64]int),
		aliasRegistered:               make(chan struct{}),
		knownMandatoryTrackProperties: cfg.knownMandatoryTrackProperties,
		tokenCache:                    NewTokenCache(cfg.maxAuthTokenCacheSize),
		tokenVerifier:                 cfg.tokenVerifier,
		maxRequestUpdates:             cfg.maxRequestUpdates,
		maxFilterRanges:               cfg.maxFilterRanges,
	}
	var first uint64
	if r == roleServer {
		first = 1
	}
	s.nextRequestID.Store(first)

	// Before the handshake, so an option we must not send is never sent. The
	// conn is left untouched and un-closed: nothing has been written to it, so
	// disposing of it stays the caller's choice.
	if err := checkOutboundSetupOptions(r, conn, cfg.setupOptions); err != nil {
		return nil, err
	}
	if err := checkOutboundSetupTokens(cfg.setupTokens); err != nil {
		return nil, err
	}
	if err := s.handshake(ctx, cfg.setupOptions); err != nil {
		_ = conn.CloseWithError(uint64(moqt.SessionProtocolViolation), err.Error())
		return nil, err
	}
	if code, err := s.checkPeerSetupOptions(); err != nil {
		_ = conn.CloseWithError(uint64(code), err.Error())
		return nil, err
	}
	if err := s.processSetupTokens(); err != nil {
		tce, _ := errors.AsType[*TokenCacheError](err)
		_ = conn.CloseWithError(uint64(tce.Code), err.Error())
		return nil, err
	}
	s.setupTokenAliases = heldSetupAliases(cfg.setupTokens, s.peerOptions)

	go s.controlSendLoop()
	go s.controlRecvLoop()

	return s, nil
}

// PeerOptions returns the SETUP options the peer advertised. The returned
// slice aliases internal state and must not be mutated.
func (s *Session) PeerOptions() []wire.KVPair { return s.peerOptions }

// webTransportConn is an optional capability a Conn adapter may implement to
// report that it runs over WebTransport. An adapter that does not implement it
// is treated as native QUIC, so the checks below are best-effort — they cover
// the wtconn adapter in this repo, not a third-party WebTransport adapter that
// stays silent.
//
// Deliberately not a Conn method: only the §9.1 PATH/AUTHORITY rules need
// it, and per CLAUDE.md anything added to that interface must land in all three
// adapters plus any external one.
type webTransportConn interface {
	IsWebTransport() bool
}

func overWebTransport(conn Conn) bool {
	wt, ok := conn.(webTransportConn)
	return ok && wt.IsWebTransport()
}

// checkOutboundSetupOptions enforces the send side of PATH (§9.1.2) and
// AUTHORITY (§9.1.1). Each says the option "MUST NOT be used by the server,
// or when WebTransport is used" — so unlike checkPeerSetupOptions, which
// handles what a peer did to us, this catches what we are about to do to a
// peer, before the SETUP goes out.
//
// It fails the open rather than dropping the offending option, because silently
// discarding it would leave a client believing it had requested an authority
// the server never saw.
func checkOutboundSetupOptions(r role, conn Conn, opts []wire.KVPair) error {
	for _, opt := range opts {
		var name string
		switch message.SetupOption(opt.Type) {
		case message.SetupOptionPath:
			name = "PATH"
		case message.SetupOptionAuthority:
			name = "AUTHORITY"
		case message.SetupOptionAuthorizationToken,
			message.SetupOptionMaxAuthTokenCache,
			message.SetupOptionMaxFilterRanges,
			message.SetupOptionMOQTImplementation,
			message.SetupOptionMaxRequestUpdates:
			continue
		default:
			continue
		}
		if r == roleServer {
			return fmt.Errorf("moqt/session: %s setup option is client-only (§9.1)", name)
		}
		if overWebTransport(conn) {
			return fmt.Errorf(
				"moqt/session: %s setup option must not be used on a WebTransport session (§9.1); "+
					"HTTP/3 carries the path and authority in the CONNECT request", name)
		}
	}
	// The server would close the session over a non-RFC 3986 value.
	if _, err := checkPathAndAuthoritySyntax(opts); err != nil {
		return fmt.Errorf("moqt/session: %w", err)
	}
	return nil
}

// checkPeerSetupOptions enforces the receive side of the PATH (§9.1.2) and
// AUTHORITY (§9.1.1) setup options. Each names three conditions under which
// a received option MUST close the session — it came from a server, it arrived
// on a WebTransport session, or the server does not support the value — with
// INVALID_PATH and INVALID_AUTHORITY respectively, whose numeric values come
// from the §12.2 registry. Returns that close code and the reason, or a nil
// error when the peer's options are acceptable.
//
// The first two are enforced. The third is not: it needs the server to be told
// which paths and authorities it serves, and that configuration does not exist
// — a server that never learns its own names cannot check them.
//
// Note the asymmetry with the role gate. A server ignores these options over
// native QUIC because receiving them there is precisely what they are for; it
// must still reject them over WebTransport, where §9.1 forbids them
// outright and HTTP/3 carries the same information in the CONNECT request.
func (s *Session) checkPeerSetupOptions() (moqt.SessionErrorCode, error) {
	overWT := overWebTransport(s.conn)
	if s.role != roleClient && !overWT {
		return checkPathAndAuthoritySyntax(s.peerOptions)
	}
	violation := func(name string) error {
		if overWT {
			return fmt.Errorf(
				"peer sent a %s setup option on a WebTransport session (§9.1)", name)
		}
		return fmt.Errorf("server sent a %s setup option, which is client-only (§9.1)", name)
	}
	for _, opt := range s.peerOptions {
		switch message.SetupOption(opt.Type) {
		case message.SetupOptionPath:
			return moqt.SessionInvalidPath, violation("PATH")
		case message.SetupOptionAuthority:
			return moqt.SessionInvalidAuthority, violation("AUTHORITY")
		case message.SetupOptionAuthorizationToken,
			message.SetupOptionMaxAuthTokenCache,
			message.SetupOptionMaxFilterRanges,
			message.SetupOptionMOQTImplementation,
			message.SetupOptionMaxRequestUpdates:
			// Legal in both directions. Listed rather than folded into the
			// default so that adding a §9.1 option fails the exhaustive
			// linter until someone decides whether a server may send it.
		default:
			// §9.1 requires a receiver ignore options it does not recognize.
		}
	}
	return moqt.SessionNoError, nil
}

// checkPathAndAuthoritySyntax checks PATH (§9.1.2) and AUTHORITY
// (§9.1.1) against RFC 3986, returning MALFORMED_PATH or
// MALFORMED_AUTHORITY as the close code.
func checkPathAndAuthoritySyntax(opts []wire.KVPair) (moqt.SessionErrorCode, error) {
	for _, opt := range opts {
		switch message.SetupOption(opt.Type) {
		case message.SetupOptionPath:
			if err := uri.CheckPathAndQuery(string(opt.ByteVal)); err != nil {
				return moqt.SessionMalformedPath, fmt.Errorf("malformed PATH setup option: %w", err)
			}
		case message.SetupOptionAuthority:
			if err := uri.CheckAuthority(string(opt.ByteVal)); err != nil {
				return moqt.SessionMalformedAuthority, fmt.Errorf("malformed AUTHORITY setup option: %w", err)
			}
		case message.SetupOptionAuthorizationToken,
			message.SetupOptionMaxAuthTokenCache,
			message.SetupOptionMaxFilterRanges,
			message.SetupOptionMOQTImplementation,
			message.SetupOptionMaxRequestUpdates:
		default:
		}
	}
	return moqt.SessionNoError, nil
}

// MaxFilterRanges returns the MAX_FILTER_RANGES value this session advertised
// (§9.1.6) — the total Range Filter range budget it will accept on any one
// subscription or fetch. 0 prohibits Range Filters. The relay enforces this
// when validating a request's Range Filters against [message.RangeFilterSet.Validate].
func (s *Session) MaxFilterRanges() uint64 { return s.maxFilterRanges }

// AllocRequestID returns the next outbound Request ID per §6.4.2.1.
func (s *Session) AllocRequestID() uint64 {
	return s.nextRequestID.Add(2) - 2
}

// Done returns a channel that is closed when the session has terminated.
func (s *Session) Done() <-chan struct{} { return s.done }

// Conn returns the connection the session runs on, as given to [Client] or
// [Server]: an application that wraps its listener's connections finds its
// own wrapper again, to tie what it knows of a session to its transport.
func (s *Session) Conn() Conn { return s.conn }

// Err returns the close cause — a *ClosedError carrying the §12.2
// error code and reason of the first Close call, or the peer's own when the
// peer closed it (Remote, whatever its code) — or nil when this side closed
// it cleanly (SessionNoError) or it is still open. The value is
// published before Done is closed, so the natural pattern
// <-sess.Done(); sess.Err() is race-free.
func (s *Session) Err() error {
	// Explicit nil check: returning a nil *ClosedError directly
	// would produce a non-nil error interface.
	if e := s.closeErr.Load(); e != nil {
		return e
	}
	return nil
}

// ClosedError is the close cause stored by [Session.Close], or of the
// peer's close, and returned by [Session.Err].
type ClosedError struct {
	Code   moqt.SessionErrorCode
	Reason string
	// Remote: the peer closed the session, with Code and Reason; a peer's
	// close is reported whatever its code, NO_ERROR too.
	Remote bool
}

func (e *ClosedError) Error() string {
	if e.Remote {
		return fmt.Sprintf("moqt/session: closed by peer with code %#x: %s", uint64(e.Code), e.Reason)
	}
	return fmt.Sprintf("moqt/session: closed with code %#x: %s", uint64(e.Code), e.Reason)
}

// Close terminates the session, cancelling the control streams and closing
// the underlying connection with the given code (§6.6). Calling Close more
// than once is safe; only the first call's code takes effect. The returned
// error is the transport's close error (nil in the common case), NOT the
// close cause — that is what [Session.Err] reports.
func (s *Session) Close(code moqt.SessionErrorCode, reason string) error {
	var cause *ClosedError
	if code != moqt.SessionNoError {
		cause = &ClosedError{Code: code, Reason: reason}
	}
	return s.terminate(cause, uint64(code), reason)
}

// terminate ends the session once, with cause as Err's (nil for none), and
// closes the connection with code and reason.
func (s *Session) terminate(cause *ClosedError, code uint64, reason string) error {
	var transportErr error
	s.closeOnce.Do(func() {
		// Publish the cause BEFORE closing done: Err must be safe to call
		// the moment Done fires.
		if cause != nil {
			s.closeErr.Store(cause)
		}
		close(s.done)
		// CancelRead first so the recv loop unblocks. The control stream
		// must not be FIN'd cleanly during session lifetime (§6.3); we
		// reset both directions instead.
		if s.recvCtrl != nil {
			s.recvCtrl.CancelRead(uint64(moqt.StreamResetSessionClosed))
		}
		if s.sendCtrl != nil {
			s.sendCtrl.CancelWrite(uint64(moqt.StreamResetSessionClosed))
		}
		transportErr = s.conn.CloseWithError(code, reason)
	})
	return transportErr
}
