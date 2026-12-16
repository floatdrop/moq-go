package relay

import (
	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/relay/internal/registry"
)

// TrackFlowLimit bounds the number of legs returned per direction.
const TrackFlowLimit = 8

// TrackFlow describes the subscriptions registered on one relay for one track.
type TrackFlow struct {
	Upstream   FlowSide // publishers and relays feeding this relay
	Downstream FlowSide // subscribers and relays served here
}

// FlowSide counts subscriptions, not sessions or distinct users.
type FlowSide struct {
	Total int       // includes any legs left out
	Legs  []FlowLeg // up to TrackFlowLimit, in registration order
}

// FlowLeg describes one registered subscription, not proof of object delivery.
type FlowLeg struct {
	ID        uint64 // process-local subscription ID, not a wire request ID
	Forward   bool   // current Forward flag
	PeerRelay bool   // dialled by this relay or marked by Config.PeerRelay
	RelayAddr string // Discovery address for a dialled session only
}

// TrackFlow reads the local registry without consulting Discovery or sending
// a request. A track with no registrations has two empty sides, even if a
// peer advertises it. The caller owns the returned slices.
func (r *Relay) TrackFlow(key track.Key) TrackFlow {
	var up, down [TrackFlowLimit]registry.Registration
	in, out := r.tracks.Sample(key, up[:], down[:])
	return TrackFlow{Upstream: flowSide(in, up[:]), Downstream: flowSide(out, down[:])}
}

func flowSide(total int, sample []registry.Registration) FlowSide {
	side := FlowSide{Total: total, Legs: make([]FlowLeg, min(total, len(sample)))}
	for i := range side.Legs {
		reg := sample[i]
		side.Legs[i] = FlowLeg{
			ID: reg.Sub.ID, Forward: reg.Sub.ForwardState() == 1, PeerRelay: reg.PeerRelay, RelayAddr: reg.RelayAddr,
		}
	}
	return side
}
