package relay

import (
	"bytes"
	"slices"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/relay/internal/registry"
)

// SessionPageLimit bounds both session and registration pages.
const SessionPageLimit = 16

// SessionInfo counts active track registrations on one connection, not
// namespace requests, FETCHes or registrations that have already ended.
type SessionInfo struct {
	ID            uint64 // relay-local, nonzero, stable until the connection ends
	Age           time.Duration
	InProcess     bool   // opened by Relay.Connect
	PeerRelay     bool   // dialled by this relay or marked by Config.PeerRelay
	RelayAddr     string // discovery address for a dialled relay only
	ReportedRelay string // unverified name for an accepted peer only
	Upstream      int
	Downstream    int
}

// SessionPage includes idle connections. Total includes rows outside the page.
type SessionPage struct {
	Total    int
	Sessions []SessionInfo
	More     bool
}

// SessionDetail pairs a session with a page of its active registrations.
type SessionDetail struct {
	Session       SessionInfo
	Registrations []SessionRegistration
	More          bool
}

// SessionRegistration is one side of a track's flow through this session.
type SessionRegistration struct {
	Track    track.FullTrackName
	Upstream bool // feeding the relay, rather than served by it
	Leg      FlowLeg
}

// ListSessions returns the first open connections with ID > after, in ID
// order. Start at zero. Each page is a fresh read of this relay.
func (r *Relay) ListSessions(after uint64) SessionPage {
	sessions, total, more := r.tracks.Sessions(after, SessionPageLimit)
	page := SessionPage{Total: total, More: more, Sessions: make([]SessionInfo, len(sessions))}
	for i, s := range sessions {
		page.Sessions[i] = sessionInfo(s)
	}
	return page
}

func sessionInfo(s registry.SessionSnapshot) SessionInfo {
	return SessionInfo{
		ID: s.ID, Age: time.Since(s.Started), InProcess: s.InProcess, PeerRelay: s.PeerRelay, RelayAddr: s.RelayAddr,
		ReportedRelay: s.ReportedRelay, Upstream: s.Upstream, Downstream: s.Downstream,
	}
}

// GetSession returns false for a closed or unknown ID. Registrations follow
// Leg.ID in ascending order, excluding the cursor (zero for the first page).
// As with TrackFlow, counters and Forward are sampled independently.
// The caller owns the returned slices, including every track name.
func (r *Relay) GetSession(id, after uint64) (SessionDetail, bool) {
	s, regs, more := r.tracks.Session(id, after, SessionPageLimit)
	if s.ID == 0 {
		return SessionDetail{}, false
	}
	out := SessionDetail{Session: sessionInfo(s), More: more, Registrations: make([]SessionRegistration, len(regs))}
	for i, reg := range regs {
		name := track.FullTrackName{Namespace: slices.Clone(reg.Track.Namespace), Name: bytes.Clone(reg.Track.Name)}
		for j := range name.Namespace {
			name.Namespace[j] = bytes.Clone(name.Namespace[j])
		}
		out.Registrations[i] = SessionRegistration{
			Track:    name,
			Upstream: reg.Output == nil,
			Leg:      flowLeg(reg.Registration),
		}
	}
	return out, true
}
