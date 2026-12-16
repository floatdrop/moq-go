package registry

import (
	"cmp"
	"slices"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/track"
)

// SessionRole records what the relay knows about a connection.
type SessionRole struct {
	InProcess, PeerRelay     bool
	RelayAddr, ReportedRelay string
}

// SessionSnapshot counts active registrations, including those outside the page.
type SessionSnapshot struct {
	SessionRole

	ID                   uint64
	Started              time.Time
	Upstream, Downstream int
	owner                *session.Session
}

// OpenSession runs before the first registration, even on a pooled upstream.
func (r *TrackRegistry) OpenSession(sess *session.Session, role SessionRole) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextSession++
	r.sessions[sess] = SessionSnapshot{SessionRole: role, ID: r.nextSession, Started: time.Now(), owner: sess}
}

// keepFirst retains up to cap(page) entries in ascending ID order.
func keepFirst[T any](page []T, v T, id func(T) uint64) []T {
	i, _ := slices.BinarySearchFunc(page, id(v), func(a T, key uint64) int { return cmp.Compare(id(a), key) })
	if i == cap(page) {
		return page
	}
	return slices.Insert(page[:min(len(page), cap(page)-1)], i, v)
}

// Sessions counts registrations for one page in a single pass.
func (r *TrackRegistry) Sessions(after uint64, limit int) (page []SessionSnapshot, total int, more bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	page = make([]SessionSnapshot, 0, min(limit, len(r.sessions)))
	for _, s := range r.sessions {
		if s.ID > after {
			more = more || len(page) == limit
			page = keepFirst(page, s, func(s SessionSnapshot) uint64 { return s.ID })
		}
	}
	if len(page) == 0 {
		return page, len(r.sessions), more
	}
	selected := make(map[*session.Session]*SessionSnapshot, len(page))
	for i := range page {
		selected[page[i].owner] = &page[i]
	}
	for _, entry := range r.tracks {
		for _, up := range entry.Upstream {
			if s := selected[up.Session]; s != nil {
				s.Upstream++
			}
		}
		for _, down := range entry.Downstream {
			if s := selected[down.Session]; s != nil {
				s.Downstream++
			}
		}
	}
	return page, len(r.sessions), more
}

// NamedRegistration references immutable name bytes and one active subscription.
type NamedRegistration struct {
	Registration

	Track track.FullTrackName
}

// Session reads only registration membership under r.mu. Read the subscription
// state and copy the selected track names after releasing it.
func (r *TrackRegistry) Session(id, after uint64, limit int) (s SessionSnapshot, page []NamedRegistration, more bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, candidate := range r.sessions {
		if candidate.ID == id {
			s = candidate
			break
		}
	}
	if s.ID == 0 {
		return s, nil, false
	}
	page = make([]NamedRegistration, 0, limit)
	add := func(entry *TrackEntry, reg Registration) {
		if reg.Sub.ID <= after {
			return
		}
		reg.SessionID, reg.SessionRole = s.ID, s.SessionRole
		more = more || len(page) == limit
		page = keepFirst(
			page,
			NamedRegistration{Track: entry.FullName, Registration: reg},
			func(v NamedRegistration) uint64 { return v.Sub.ID },
		)
	}
	// All edits of either slice hold the registry write lock.
	for _, entry := range r.tracks {
		for _, up := range entry.Upstream {
			if up.Session == s.owner {
				s.Upstream++
				add(entry, Registration{Sub: &up.Subscription, Input: up.Input})
			}
		}
		for _, down := range entry.Downstream {
			if down.Session == s.owner {
				s.Downstream++
				add(entry, Registration{Sub: &down.Subscription, Output: &down.Output})
			}
		}
	}
	return s, page, more
}
