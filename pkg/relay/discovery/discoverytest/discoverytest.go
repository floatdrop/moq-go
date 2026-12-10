// Package discoverytest is a suite of the [discovery.DiscoveryStore]
// contract, for any backend to run. [Run] checks what the interface's
// documentation promises through one store per relay address, as a
// distributed backend gives each relay its own, and lets the stores settle
// before it reads what another store was given.
package discoverytest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"
)

// Stores is a backend under test. Store[i] advertises for Addr[i], and
// Settle returns once every store's reads and watches have taken what each
// store was given. A single-instance backend gives one store under every
// address, and a Settle that does nothing.
type Stores struct {
	Store  []discovery.DiscoveryStore
	Addr   []string
	Settle func()
}

// Open runs test against a backend of n relay addresses, n at least 1,
// set up as the backend needs, and tears it down once test returns.
type Open func(t *testing.T, n int, test func(t *testing.T, s Stores))

// Run checks the contract, a subtest for each promise, each on a backend
// open gives it.
func Run(t *testing.T, open Open) {
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { open(t, c.n, c.test) })
	}
}

// wait bounds each read of a watch: an event that does not come within it
// is missing.
const wait = 5 * time.Second

var cases = []struct {
	name string
	n    int
	test func(t *testing.T, s Stores)
}{
	{"PublishFindTrack", 2, publishFindTrack},
	{"TrackOnTwoRelays", 2, trackOnTwoRelays},
	{"PublishTrackAgain", 2, publishTrackAgain},
	{"UnpublishTrack", 2, unpublishTrack},
	{"FindNamespace", 2, findNamespace},
	{"UnpublishNamespace", 2, unpublishNamespace},
	{"WatchTracks", 2, watchTracks},
	{"WatchNamespaces", 2, watchNamespaces},
	{"WatchEndsWithCtx", 1, watchEndsWithCtx},
	{"LaggingWatchEnds", 1, laggingWatchEnds},
	{"Withdraw", 2, withdraw},
	{"WithdrawNothing", 1, withdrawNothing},
	{"Close", 1, closeStore},
}

// Namespace is the namespace of fields.
func Namespace(fields ...string) wire.TrackNamespace {
	out := make(wire.TrackNamespace, len(fields))
	for i, f := range fields {
		out[i] = []byte(f)
	}
	return out
}

// Track is the advertisement of the track name under ns, by the relay at
// addr.
func Track(addr string, name string, ns ...string) discovery.TrackInfo {
	n := Namespace(ns...)
	return discovery.TrackInfo{
		Key:       track.NewKey(n, []byte(name)),
		FullName:  track.FullTrackName{Namespace: n, Name: []byte(name)},
		RelayAddr: addr,
	}
}

// Prefix is the advertisement of the namespace prefix fields, by the relay
// at addr.
func Prefix(addr string, fields ...string) discovery.NamespaceInfo {
	return discovery.NamespaceInfo{Prefix: Namespace(fields...), RelayAddr: addr}
}

func must(t *testing.T, what string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

// tracksAt is FindTrack's answer from st, as "addr" strings, sorted, each
// with its properties after a slash when there are any.
func tracksAt(t *testing.T, st discovery.DiscoveryStore, key track.Key) []string {
	t.Helper()
	found, err := st.FindTrack(t.Context(), key)
	must(t, "FindTrack", err)
	out := make([]string, 0, len(found))
	for _, info := range found {
		if info.Key != key {
			t.Errorf("FindTrack of %v returned the key %v", key, info.Key)
		}
		s := info.RelayAddr
		if len(info.Properties) > 0 {
			s += "/" + string(info.Properties)
		}
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

// spaces takes a Find of namespaces as "addr prefix" strings, sorted.
func spaces(t *testing.T) func([]discovery.NamespaceInfo, error) []string {
	return func(found []discovery.NamespaceInfo, err error) []string {
		t.Helper()
		must(t, "Find", err)
		out := make([]string, 0, len(found))
		for _, info := range found {
			out = append(out, info.RelayAddr+" "+info.Prefix.String())
		}
		slices.Sort(out)
		return out
	}
}

func is[T comparable](t *testing.T, what string, got, want []T) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s: %v, want %v", what, got, want)
	}
}

func publishFindTrack(t *testing.T, s Stores) {
	cam := Track(s.Addr[0], "cam1", "video")
	cam.Properties = []byte("p")
	must(t, "PublishTrack", s.Store[0].PublishTrack(t.Context(), cam))
	is(t, "FindTrack where published", tracksAt(t, s.Store[0], cam.Key), []string{s.Addr[0] + "/p"})
	s.Settle()
	for i, st := range s.Store {
		is(t, fmt.Sprintf("FindTrack at store %d", i), tracksAt(t, st, cam.Key), []string{s.Addr[0] + "/p"})
	}
	other := Track(s.Addr[0], "cam2", "video")
	is(t, "FindTrack of a track none advertises", tracksAt(t, s.Store[1], other.Key), []string{})
}

func trackOnTwoRelays(t *testing.T, s Stores) {
	for i := range 2 {
		must(t, "PublishTrack", s.Store[i].PublishTrack(t.Context(), Track(s.Addr[i], "cam1", "video")))
	}
	s.Settle()
	want := slices.Sorted(slices.Values(s.Addr[:2]))
	for i, st := range s.Store {
		is(t, fmt.Sprintf("FindTrack at store %d", i), tracksAt(t, st, Track("", "cam1", "video").Key), want)
	}
}

func publishTrackAgain(t *testing.T, s Stores) {
	cam := Track(s.Addr[0], "cam1", "video")
	for _, p := range []string{"one", "two"} {
		cam.Properties = []byte(p)
		must(t, "PublishTrack", s.Store[0].PublishTrack(t.Context(), cam))
	}
	s.Settle()
	for i, st := range s.Store {
		is(t, fmt.Sprintf("FindTrack at store %d", i), tracksAt(t, st, cam.Key), []string{s.Addr[0] + "/two"})
	}
}

func unpublishTrack(t *testing.T, s Stores) {
	cam := Track(s.Addr[0], "cam1", "video")
	must(t, "PublishTrack", s.Store[0].PublishTrack(t.Context(), cam))
	s.Settle()
	must(t, "UnpublishTrack", s.Store[0].UnpublishTrack(t.Context(), cam.Key, s.Addr[0]))
	must(t, "UnpublishTrack of a track not advertised",
		s.Store[0].UnpublishTrack(t.Context(), Track("", "cam2", "video").Key, s.Addr[0]))
	s.Settle()
	for i, st := range s.Store {
		is(t, fmt.Sprintf("FindTrack at store %d", i), tracksAt(t, st, cam.Key), []string{})
	}
}

func findNamespace(t *testing.T, s Stores) {
	for _, fields := range [][]string{{"a"}, {"a", "b"}, {"a", "b", "c", "d"}, {"x"}} {
		must(t, "PublishNamespace", s.Store[0].PublishNamespace(t.Context(), Prefix(s.Addr[0], fields...)))
	}
	must(t, "PublishNamespace", s.Store[1].PublishNamespace(t.Context(), Prefix(s.Addr[1], "a", "b")))
	s.Settle()
	a, b := s.Addr[0], s.Addr[1]
	for i, st := range s.Store {
		ctx := t.Context()
		got := spaces(t)(st.FindNamespace(ctx, Namespace("a", "b", "c")))
		is(t, fmt.Sprintf("FindNamespace a/b/c at store %d", i), got,
			sorted(a+" /a", a+" /a/b", b+" /a/b"))
		got = spaces(t)(st.FindNamespacesUnder(ctx, Namespace("a")))
		is(t, fmt.Sprintf("FindNamespacesUnder a at store %d", i), got,
			sorted(a+" /a", a+" /a/b", b+" /a/b", a+" /a/b/c/d"))
		got = spaces(t)(st.FindNamespacesUnder(ctx, nil))
		is(t, fmt.Sprintf("FindNamespacesUnder the empty prefix at store %d", i), got,
			sorted(a+" /a", a+" /a/b", b+" /a/b", a+" /a/b/c/d", a+" /x"))
		got = spaces(t)(st.FindNamespace(ctx, Namespace("y")))
		is(t, fmt.Sprintf("FindNamespace y at store %d", i), got, []string{})
	}
}

func sorted(s ...string) []string { return slices.Sorted(slices.Values(s)) }

func unpublishNamespace(t *testing.T, s Stores) {
	must(t, "PublishNamespace", s.Store[0].PublishNamespace(t.Context(), Prefix(s.Addr[0], "room")))
	s.Settle()
	must(t, "UnpublishNamespace", s.Store[0].UnpublishNamespace(t.Context(), Namespace("room"), s.Addr[0]))
	must(t, "UnpublishNamespace of a namespace not advertised",
		s.Store[0].UnpublishNamespace(t.Context(), Namespace("hall"), s.Addr[0]))
	s.Settle()
	for i, st := range s.Store {
		got := spaces(t)(st.FindNamespacesUnder(t.Context(), nil))
		is(t, fmt.Sprintf("FindNamespacesUnder at store %d", i), got, []string{})
	}
}

// view is what a watch said, applied in order: the advertisements it
// holds, by key, and a description of each event that broke the contract.
type view[E any] struct {
	t    *testing.T
	ch   <-chan E
	key  func(E) (op discovery.Op, key, desc string)
	held map[string]string
	done bool // OpSnapshotDone came
}

func watchOf[E any](t *testing.T, ch <-chan E, key func(E) (discovery.Op, string, string)) *view[E] {
	return &view[E]{t: t, ch: ch, key: key, held: map[string]string{}}
}

// take reads n events, failing the test if one is missing or breaks the
// contract: an OpPublish of what it holds already, the same, an
// OpUnpublish of what it does not hold, or a second OpSnapshotDone.
func (v *view[E]) take(n int) {
	v.t.Helper()
	for i := range n {
		select {
		case ev, ok := <-v.ch:
			if !ok {
				v.t.Fatalf("the watch ended after %d of %d events", i, n)
			}
			v.apply(ev)
		case <-time.After(wait):
			v.t.Fatalf("%d of %d events came", i, n)
		}
	}
}

func (v *view[E]) apply(ev E) {
	v.t.Helper()
	op, key, desc := v.key(ev)
	switch op {
	case discovery.OpSnapshotDone:
		if v.done {
			v.t.Errorf("a second OpSnapshotDone")
		}
		v.done = true
	case discovery.OpPublish:
		if was, ok := v.held[key]; ok && was == desc {
			v.t.Errorf("OpPublish of %s, which it held already", desc)
		}
		v.held[key] = desc
	case discovery.OpUnpublish:
		if _, ok := v.held[key]; !ok {
			v.t.Errorf("OpUnpublish of %s, which it did not hold", key)
		}
		delete(v.held, key)
	}
}

// quiet fails the test if an event comes within d, or the watch ends.
func (v *view[E]) quiet(d time.Duration) {
	v.t.Helper()
	select {
	case ev, ok := <-v.ch:
		if !ok {
			v.t.Fatalf("the watch ended")
		}
		_, _, desc := v.key(ev)
		v.t.Errorf("an event more: %s", desc)
	case <-time.After(d):
	}
}

// holds is what the view holds, sorted.
func (v *view[E]) holds() []string {
	return slices.Sorted(func(yield func(string) bool) {
		for _, d := range v.held {
			if !yield(d) {
				return
			}
		}
	})
}

func trackEvent(ev discovery.TrackEvent) (discovery.Op, string, string) {
	key := ev.Info.RelayAddr + " " + ev.Info.FullName.Namespace.String() + " " + string(ev.Info.FullName.Name)
	return ev.Op, key, key + " " + string(ev.Info.Properties)
}

func namespaceEvent(ev discovery.NamespaceEvent) (discovery.Op, string, string) {
	key := ev.Info.RelayAddr + " " + ev.Info.Prefix.String()
	return ev.Op, key, key
}

func watchTracks(t *testing.T, s Stores) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cam1, cam2 := Track(s.Addr[0], "cam1", "video"), Track(s.Addr[0], "cam2", "video")
	must(t, "PublishTrack", s.Store[0].PublishTrack(ctx, cam1))
	s.Settle()
	ch, err := s.Store[1].WatchTracks(ctx)
	must(t, "WatchTracks", err)
	v := watchOf(t, ch, trackEvent)
	v.take(2) // the snapshot, then its end
	if !v.done {
		t.Fatal("no OpSnapshotDone after the snapshot")
	}
	a := s.Addr[0]
	is(t, "the snapshot", v.holds(), []string{a + " /video cam1 "})

	must(t, "PublishTrack", s.Store[0].PublishTrack(ctx, cam2))
	must(t, "UnpublishTrack", s.Store[0].UnpublishTrack(ctx, cam1.Key, a))
	cam2.Properties = []byte("p")
	must(t, "PublishTrack", s.Store[0].PublishTrack(ctx, cam2))
	s.Settle()
	// A distributed backend may coalesce cam2's two advertisements.
	for !slices.Equal(v.holds(), []string{a + " /video cam2 p"}) {
		v.take(1)
	}
	v.quiet(100 * time.Millisecond)
}

func watchNamespaces(t *testing.T, s Stores) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a, b := s.Addr[0], s.Addr[1]
	must(t, "PublishNamespace", s.Store[0].PublishNamespace(ctx, Prefix(a, "room", "1")))
	s.Settle()
	ch, err := s.Store[1].WatchNamespaces(ctx)
	must(t, "WatchNamespaces", err)
	v := watchOf(t, ch, namespaceEvent)
	v.take(2)
	is(t, "the snapshot", v.holds(), []string{a + " /room/1"})
	must(t, "PublishNamespace", s.Store[0].PublishNamespace(ctx, Prefix(a, "room", "2")))
	must(t, "PublishNamespace", s.Store[1].PublishNamespace(ctx, Prefix(b, "room", "3")))
	must(t, "UnpublishNamespace", s.Store[0].UnpublishNamespace(ctx, Namespace("room", "1"), a))
	s.Settle()
	v.take(3)
	is(t, "the follow", v.holds(), sorted(a+" /room/2", b+" /room/3"))
	v.quiet(100 * time.Millisecond)
}

func watchEndsWithCtx(t *testing.T, s Stores) {
	ctx, cancel := context.WithCancel(t.Context())
	tracks, err := s.Store[0].WatchTracks(ctx)
	must(t, "WatchTracks", err)
	spaces, err := s.Store[0].WatchNamespaces(ctx)
	must(t, "WatchNamespaces", err)
	cancel()
	for _, ended := range []func() bool{drained(tracks), drained(spaces)} {
		if !ended() {
			t.Error("a watch whose ctx ended is open")
		}
	}
}

// drained reads ch until it is closed, and reports whether it was within
// wait.
func drained[E any](ch <-chan E) func() bool {
	return func() bool {
		timeout := time.After(wait)
		for {
			select {
			case _, ok := <-ch:
				if !ok {
					return true
				}
			case <-timeout:
				return false
			}
		}
	}
}

// laggingWatchEnds has a watch that is not read fall behind: Publish must
// not wait on it, and it must deliver every event, in order, or end.
func laggingWatchEnds(t *testing.T, s Stores) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ch, err := s.Store[0].WatchNamespaces(ctx)
	must(t, "WatchNamespaces", err)
	const n = 1000
	published := make(chan error, 1)
	go func() {
		for i := range n {
			if err := s.Store[0].PublishNamespace(ctx, Prefix(s.Addr[0], "room", strconv.Itoa(i))); err != nil {
				published <- err
				return
			}
		}
		published <- nil
	}()
	select {
	case err := <-published:
		must(t, "PublishNamespace", err)
	case <-time.After(wait):
		t.Fatal("PublishNamespace waits on a watch that is not read")
	}
	s.Settle()
	got := 0
	for {
		select {
		case ev, ok := <-ch:
			switch {
			case !ok:
				return // it ended: the consumer watches again
			case ev.Op == discovery.OpSnapshotDone:
				continue
			case ev.Op != discovery.OpPublish ||
				!bytes.Equal(ev.Info.Prefix[len(ev.Info.Prefix)-1], []byte(strconv.Itoa(got))):
				t.Fatalf("event %d is %v %v: one was dropped", got, ev.Op, ev.Info.Prefix)
			}
			if got++; got == n {
				return // every event came
			}
		case <-time.After(wait):
			t.Fatalf("the watch is open, and %d of %d events came", got, n)
		}
	}
}

func withdraw(t *testing.T, s Stores) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a, b := s.Addr[0], s.Addr[1]
	for i, addr := range []string{a, b} {
		must(t, "PublishTrack", s.Store[i].PublishTrack(ctx, Track(addr, "cam1", "video")))
		must(t, "PublishNamespace", s.Store[i].PublishNamespace(ctx, Prefix(addr, "video")))
	}
	s.Settle()
	ch, err := s.Store[1].WatchNamespaces(ctx)
	must(t, "WatchNamespaces", err)
	v := watchOf(t, ch, namespaceEvent)
	v.take(3)

	must(t, "Withdraw", s.Store[0].Withdraw(ctx, a))
	s.Settle()
	v.take(1)
	is(t, "the watch after Withdraw", v.holds(), []string{b + " /video"})
	for i, st := range s.Store {
		is(t, fmt.Sprintf("FindTrack at store %d", i), tracksAt(t, st, Track("", "cam1", "video").Key), []string{b})
		got := spaces(t)(st.FindNamespacesUnder(ctx, nil))
		is(t, fmt.Sprintf("FindNamespacesUnder at store %d", i), got, []string{b + " /video"})
	}

	for what, err := range map[string]error{
		"PublishTrack":     s.Store[0].PublishTrack(ctx, Track(a, "cam2", "video")),
		"PublishNamespace": s.Store[0].PublishNamespace(ctx, Prefix(a, "room")),
	} {
		if !errors.Is(err, discovery.ErrWithdrawn) {
			t.Errorf("%s after Withdraw: %v, want ErrWithdrawn", what, err)
		}
	}
	must(t, "UnpublishTrack after Withdraw", s.Store[0].UnpublishTrack(ctx, Track("", "cam1", "video").Key, a))
	must(t, "UnpublishNamespace after Withdraw", s.Store[0].UnpublishNamespace(ctx, Namespace("video"), a))
	must(t, "a second Withdraw", s.Store[0].Withdraw(ctx, a))
	s.Settle()
	is(t, "FindTrack where withdrawn", tracksAt(t, s.Store[0], Track("", "cam1", "video").Key), []string{b})
	if _, err := s.Store[0].WatchTracks(ctx); err != nil {
		t.Errorf("WatchTracks after Withdraw: %v", err)
	}
	v.quiet(100 * time.Millisecond)
}

func withdrawNothing(t *testing.T, s Stores) {
	must(t, "Withdraw of an address that advertised nothing", s.Store[0].Withdraw(t.Context(), s.Addr[0]))
}

func closeStore(t *testing.T, s Stores) {
	ctx := t.Context()
	st, a := s.Store[0], s.Addr[0]
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch, err := st.WatchNamespaces(wctx)
	must(t, "WatchNamespaces", err)
	must(t, "Close", st.Close())
	if !drained(ch)() {
		t.Error("a watch is open after Close")
	}
	cam := Track(a, "cam1", "video")
	_, findTrack := st.FindTrack(ctx, cam.Key)
	_, findNamespace := st.FindNamespace(ctx, Namespace("video"))
	_, findUnder := st.FindNamespacesUnder(ctx, nil)
	_, watchTracks := st.WatchTracks(ctx)
	_, watchNamespaces := st.WatchNamespaces(ctx)
	for what, err := range map[string]error{
		"PublishTrack":        st.PublishTrack(ctx, cam),
		"UnpublishTrack":      st.UnpublishTrack(ctx, cam.Key, a),
		"FindTrack":           findTrack,
		"PublishNamespace":    st.PublishNamespace(ctx, Prefix(a, "video")),
		"UnpublishNamespace":  st.UnpublishNamespace(ctx, Namespace("video"), a),
		"FindNamespace":       findNamespace,
		"FindNamespacesUnder": findUnder,
		"WatchTracks":         watchTracks,
		"WatchNamespaces":     watchNamespaces,
		"Withdraw":            st.Withdraw(ctx, a),
	} {
		if !errors.Is(err, discovery.ErrClosed) {
			t.Errorf("%s after Close: %v, want ErrClosed", what, err)
		}
	}
}
