package relaynet

import (
	"github.com/quic-go/quic-go"
	"github.com/quic-go/webtransport-go"
)

// Option customises the QUIC and WebTransport plumbing that [Listen],
// [DialQUIC] and [DialWebTransport] build. Every entry point takes them
// variadically, so a caller can tune each leg of a relay independently — the
// downstream listener and a cross-relay upstream dial do not have to agree.
type Option func(*config)

// config is what the Options of one entry point build.
type config struct {
	quic           *quic.Config
	wt             webtransport.Config
	udpSendWriters int
}

// WithUDPSendWriters spreads Listen's UDP sends over count Go handles of its
// one socket: each connection's packets are written by its own goroutine, on
// the handle its peer's address hashes to. Go serializes the writes on a
// handle, holding its lock through the system call, so with one handle — the
// default, for 0 or 1 — a listener has a single goroutine in sendmsg at a
// time however many connections are waiting, and past about a thousand
// participants in a call that queue is the relay's bottleneck (see "Parallel
// UDP sends" in cmd/relay's README). The handles share the kernel socket, so
// address, port and socket options are the listener's, and a write's error is
// its own.
// More handles spend CPU on contention for that socket in the kernel.
//
// Linux only: other operating systems keep one handle, as parallel sends on
// one socket measured slower on macOS. Values outside 0 through 16 make Listen
// fail on every OS. DialQUIC and DialWebTransport ignore it.
func WithUDPSendWriters(count int) Option {
	return func(c *config) { c.udpSendWriters = count }
}

// WithQUICConfig returns an [Option] that runs tune over the [quic.Config] the
// entry point is about to use, once the relay's defaults have been populated.
// Passing it more than once applies the hooks in order.
//
// The hook mutates those defaults rather than replacing them, so a caller
// changing one knob keeps tracking every other default this package sets, and
// gains any it adds later. That is what makes it usable for the knob it exists
// for: quic.Config fields that only a patched or forked quic-go defines — a
// pluggable congestion controller, say — can be set here without this package
// ever naming them, and without the caller having to restate the settings MOQT
// needs around them.
//
// Three of those settings are not the caller's to turn off on a [Listen]: the
// dual listener's WebTransport half refuses a connection missing DATAGRAM,
// stream-reset partial delivery or stream credit release, so Listen re-asserts
// all three after the hooks run. [DialWebTransport] turns stream credit release
// back on too, as webtransport-go's own Dial does, and need not re-assert the
// other two: webtransport-go refuses their omission up front, before any packet
// is sent. [DialQUIC] has no such guard and none is added here: the config goes
// straight to quic-go, and a caller who disables DATAGRAM on a cross-relay leg
// owns the consequence, which is that objects this relay would have sent as
// datagrams (§11.2) stop crossing that hop with only a Debug line to show for it.
func WithQUICConfig(tune func(*quic.Config)) Option {
	return func(c *config) { tune(c.quic) }
}

// WithWebTransportConfig returns an [Option] that runs tune over the
// [webtransport.Config] the entry point is about to use: the session flow
// control it advertises to the peer, which a peer of the current WebTransport
// draft needs before it can open any stream. Passing it more than once applies
// the hooks in order. It applies to the WebTransport legs, [Listen] and
// [DialWebTransport]; [DialQUIC] has none and ignores it.
//
// The hook sees the relay's defaults already populated — 1024 bidirectional
// streams, 1024 unidirectional streams and 64 MiB of data — and mutates them,
// as [WithQUICConfig] does. Mind webtransport-go's encoding when lowering one:
// a zero field is not advertised at all, which a peer of the current draft
// reads as a zero limit anyway, while a negative one advertises an explicit 0.
func WithWebTransportConfig(tune func(*webtransport.Config)) Option {
	return func(c *config) { tune(&c.wt) }
}

// configure applies opts to a fresh copy of the relay's default QUIC and
// WebTransport tuning.
func configure(opts []Option) config {
	cfg := config{quic: defaultQUICConfig(), wt: defaultWebTransportConfig()}
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}
