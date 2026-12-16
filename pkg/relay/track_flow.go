package relay

import (
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/relay/internal/registry"
)

// TrackFlowLimit bounds the number of legs returned per direction.
const TrackFlowLimit = 8

// TrackFlow describes the subscriptions registered on one relay for one track.
type TrackFlow struct {
	Traffic    *TrackTraffic // nil when there is no local track entry
	Upstream   FlowSide      // publishers and relays feeding this relay
	Downstream FlowSide      // subscribers and relays served here
}

// TrackTraffic counts live objects, not cached FETCH replies. Counters are
// sampled independently. Compare samples only within the same relay and Epoch.
type TrackTraffic struct {
	Epoch         uint64        // changes when the track entry is recreated
	Elapsed       time.Duration // since the entry was created, on the relay's clock
	Received      uint64        // complete objects accepted after deduplication
	PayloadBytes  uint64        // just their payloads, excluding properties
	LastObjectAgo time.Duration // since the last receipt, meaningful if Received != 0
	Queued        uint64        // per downstream; not confirmed delivery
	Dropped       uint64        // ObjectDropped, including datagrams lost after queueing
	StreamResets  uint64        // SubgroupStreamReset events
	SlowResets    uint64        // SubscriptionResetSlowReader events, not distinct clients
}

// FlowSide counts subscriptions, not sessions or distinct users.
type FlowSide struct {
	Total int       // includes any legs left out
	Legs  []FlowLeg // up to TrackFlowLimit, in registration order
}

// FlowLeg describes one registered subscription, not proof of object delivery.
type FlowLeg struct {
	SessionID     uint64 // relay-local connection ID for GetSession
	Objects       uint64 // accepted upstream, queued downstream
	Shared        bool   // shared upstream alias; Objects is not attributable and omitted
	Dropped       uint64 // downstream only
	StreamResets  uint64 // downstream only
	ID            uint64 // process-local subscription ID, not a wire request ID
	Forward       bool   // current Forward flag
	PeerRelay     bool   // dialled by this relay or marked by Config.PeerRelay
	RelayAddr     string // Discovery address for a dialled session only
	ReportedRelay string // unverified name for an accepted peer only
}

// TrackFlow reads the local registry without consulting Discovery or sending
// a request. A track with no registrations has two empty sides, even if a
// peer advertises it. The caller owns the returned slices.
func (r *Relay) TrackFlow(key track.Key) TrackFlow {
	var up, down [TrackFlowLimit]registry.Registration
	in, out, t := r.tracks.Sample(key, up[:], down[:])
	if t == nil {
		return TrackFlow{}
	}
	f := TrackFlow{Upstream: flowSide(in, up[:]), Downstream: flowSide(out, down[:])}
	f.Traffic = &TrackTraffic{
		Epoch:        t.Epoch,
		Received:     t.Received.Load(),
		PayloadBytes: t.PayloadBytes.Load(),
		Queued:       t.Queued.Load(),
		Dropped:      t.Dropped.Load(),
		StreamResets: t.StreamResets.Load(),
		SlowResets:   t.SlowResets.Load(),
	}
	last := time.Duration(t.Last.Load())
	f.Traffic.Elapsed = time.Since(t.Start)
	if f.Traffic.Received != 0 {
		f.Traffic.LastObjectAgo = f.Traffic.Elapsed - last
	}
	return f
}

func flowSide(total int, sample []registry.Registration) FlowSide {
	side := FlowSide{Total: total, Legs: make([]FlowLeg, min(total, len(sample)))}
	for i := range side.Legs {
		side.Legs[i] = flowLeg(sample[i])
	}
	return side
}

func flowLeg(reg registry.Registration) FlowLeg {
	leg := FlowLeg{
		SessionID: reg.SessionID, ID: reg.Sub.ID, Forward: reg.Sub.ForwardState() == 1,
		PeerRelay: reg.PeerRelay, RelayAddr: reg.RelayAddr, ReportedRelay: reg.ReportedRelay,
	}
	if reg.Input != nil {
		leg.Objects, leg.Shared = reg.Input.ObjectCount()
	}
	if reg.Output != nil {
		leg.Objects = reg.Output.Queued.Load()
		leg.Dropped = reg.Output.Dropped.Load()
		leg.StreamResets = reg.Output.StreamResets.Load()
	}
	return leg
}
