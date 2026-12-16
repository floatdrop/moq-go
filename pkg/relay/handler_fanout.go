package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/relay/cache"
	"github.com/floatdrop/moq-go/pkg/relay/internal/registry"
)

// fwdObject pairs a SubgroupObject with its absolute Object ID: filtering
// punches holes in the forwarded sequence, so the writer re-encodes the
// §11.3.1 ObjectIDDelta against its own outbound stream.
type fwdObject struct {
	obj        *message.SubgroupObject
	absID      uint64
	enqueuedAt time.Time // stamped in publish; used for the §5.2 lag window
	// headerAt is when the relay read the Object's last header byte, from
	// which §5.2 measures OBJECT_DELIVERY_TIMEOUT.
	headerAt time.Time

	// maxCacheAge is the upstream's MAX_CACHE_DURATION (§10.3), zero for no
	// limit: the Object is not forwarded once older than that.
	maxCacheAge time.Duration

	// first marks the subgroup's true first object (§11.3.1 FIRST_OBJECT);
	// only an outbound stream beginning with it sets the bit.
	first bool

	// follows reports that the Object handed to the writer before this one
	// was read just before it from the same inbound stream, with only
	// Objects the subscriber's filters rejected between (see
	// [subgroupWriter.admit]).
	follows bool

	// pubTimeouts is [subgroupWriterSet.pubTimeouts] when this Object was
	// published: nil until the Subgroup's first Object was forwarded. Never
	// written through.
	pubTimeouts *message.DeliveryTimeouts
}

// inboundPos is an Object's place on its inbound subgroup stream: the stream,
// and how many Objects had been read from it, this one included.
type inboundPos struct {
	src *session.IncomingSubgroupStream
	seq uint64
}

// subgroupWriterSet is the payload of a [registry.SharedSubgroup]: one
// outbound writer per downstream subscriber for a (GroupID, SubgroupID),
// shared by every inbound stream contributing that Subgroup. All access holds
// [registry.SharedSubgroup.Mu].
//
// A nil writer records a sub that was not Established when scanned, so it is
// not retried.
type subgroupWriterSet struct {
	writers map[*registry.DownstreamSub]*subgroupWriter
	// hdr is the first contributor's SUBGROUP_HEADER, reused for every writer;
	// TrackAlias is overwritten per subscriber.
	hdr message.SubgroupHeader
	// gen is the downstream generation at the last joiner scan; the scan is
	// skipped while it is unchanged.
	gen uint64
	// opened numbers the writers joiner scans open (see [subgroupWriter.seq]).
	opened uint64
	// reading holds the Objects contributors are part way through, a few at a
	// time (see [subgroupWriterSet.noteHeader]).
	reading []objHeard

	// lowest is the lowest Object ID forwarded, if forwarded. Objects are
	// published in ascending order (§2.2), so a FIRST_OBJECT claim (§11.3.1)
	// for a higher ID is wrong, whether or not a given subscriber got the
	// lower one. A new set starts from the ledger's
	// ([registry.TrackEntry.LowestForwarded]), so it holds across contributors
	// within the ledger's window; for the same reason
	// [subgroupWriterSet.outcome] measures a clean contributor's coverage
	// from it.
	lowest    uint64
	forwarded bool
	// runLo and runHi are the lowest and highest Object IDs forwarded
	// through this set, if hasRun; unbroken reports that every ID between
	// them was (see [subgroupWriterSet.admitAgedOut]).
	runLo, runHi     uint64
	hasRun, unbroken bool

	// cleanFrom is the lowest Object ID from which a contributor that ended
	// cleanly delivered every Object, if sawClean: 0 for one whose stream
	// starts the Subgroup (§11.3.1 FIRST_OBJECT), else its first Object's
	// (see [subgroupWriterSet.outcome]). resetCode is a reset contributor's
	// code, used when none ended cleanly.
	cleanFrom uint64
	sawClean  bool
	resetCode moqt.StreamResetCode

	// pubTimeouts points at firstTimeouts once the Subgroup's first Object
	// was forwarded: the publisher's §5.2 delivery timeouts for the Subgroup,
	// "the Object Property when present on the first object of the subgroup,
	// and the Track Property otherwise" (§10.1, §10.2). A replay stream (a
	// joiner's, or one reopened after a gap) starts past that Object, so its
	// session cannot find the override itself (see
	// [session.OutgoingSubgroupStream.WriteObjectReceivedAt]). Set once, and
	// handed to writers on every later [fwdObject]. While nil, as when the
	// relay never saw the first Object, writers keep the Track's.
	pubTimeouts   *message.DeliveryTimeouts
	firstTimeouts message.DeliveryTimeouts
}

// claimFirst records that the Object at objectID is forwarded and reports
// whether it starts the Subgroup: its contributor claims so (claimed) and no
// lower ID was forwarded (see subgroupWriterSet.lowest). Callers hold sg.Mu.
func (s *subgroupWriterSet) claimFirst(objectID uint64, claimed bool) bool {
	lowest := !s.forwarded || objectID < s.lowest
	if lowest {
		s.lowest, s.forwarded = objectID, true
	}
	switch {
	case !s.hasRun:
		s.runLo, s.runHi, s.hasRun, s.unbroken = objectID, objectID, true, true
	case s.runHi < math.MaxUint64 && objectID == s.runHi+1:
		s.runHi = objectID
	case s.runLo > 0 && objectID == s.runLo-1:
		s.runLo = objectID
	default:
		s.runLo, s.runHi, s.unbroken = min(s.runLo, objectID), max(s.runHi, objectID), false
	}
	return claimed && lowest
}

// leave records how one contributor ended: reset with code, or cleanly after
// delivering every Object from coverFrom on. covers is false for a replay
// stream that ended before its first Object, which vouches for none. Callers
// hold sg.Mu.
func (s *subgroupWriterSet) leave(reset bool, code moqt.StreamResetCode, covers bool, coverFrom uint64) {
	switch {
	case reset:
		s.resetCode = code
	case covers && (!s.sawClean || coverFrom < s.cleanFrom):
		s.cleanFrom, s.sawClean = coverFrom, true
	}
}

// fedWriters returns the writers an Object was enqueued to: a contributor
// that leaves while others still feed the Subgroup waits for their first
// open (see [awaitStarted]), not for writers with nothing to open. The
// caller holds sg.Mu.
func (s *subgroupWriterSet) fedWriters() []*subgroupWriter {
	var ws []*subgroupWriter
	for _, w := range s.writers {
		if w != nil && w.fed {
			ws = append(ws, w)
		}
	}
	return ws
}

// outcome reports whether the merged streams end with a reset, and with which
// code, once every contributor has left. §11.3.2: "If a sender closes the
// stream before delivering all such objects to the QUIC stream, it MUST reset
// the stream." A clean contributor delivered every Object from cleanFrom on,
// so they FIN only if every Object forwarded below cleanFrom was followed by
// the next one up to it: an unbroken run from the lowest one forwarded
// (subgroupWriterSet.lowest) reaching cleanFrom - 1. Otherwise a reset
// contributor may have held Objects between that nobody forwarded, and they
// reset with CANCELLED.
//
// Deviation: lowest also counts what the ledger saw forwarded through an
// earlier set of the Subgroup, released when its last contributor left, whose
// run is forgotten; so a contributor arriving after that resets unless it
// covers from lowest, even if it did continue the earlier run, where §11.3.2
// says a sender that "has delivered all objects in a Subgroup ... MUST close
// the stream with a FIN".
//
// Interpretation: Objects below the lowest one forwarded count as before the
// Start Location, as for a joiner (see subgroupWriter.incomplete), so a lone
// replay upstream's FIN still FINs. The run is broken, and the streams reset,
// whenever Object IDs are forwarded out of order or are not consecutive (the
// Group split across Subgroups): the relay cannot tell a skipped ID from one
// that does not exist. Callers hold sg.Mu.
func (s *subgroupWriterSet) outcome() (reset bool, code moqt.StreamResetCode) {
	switch {
	case !s.sawClean:
		return true, s.resetCode
	case s.cleanFrom <= s.lowest,
		s.unbroken && s.runLo == s.lowest && s.runHi >= s.cleanFrom-1:
		return false, 0
	}
	return true, moqt.StreamResetCancelled
}

// admitAgedOut reports whether an Object at objectID of the Subgroup hdr
// names, which [registry.TrackEntry.ClaimDelivered] returned as claim, may be
// forwarded. Only a [registry.ClaimAgedOut] one may not: with its Group out of
// the dedup window, it goes on only above every Object forwarded through this
// set, where it can neither repeat one nor arrive out of order (§2.2). That
// covers a single upstream's open stream. One this set is known to have
// forwarded (an end of its run, or inside an unbroken one) is a redundant
// copy, dropped as [registry.ClaimRedundant] would be.
//
// Any other is dropped, and each stream it would have gone on is marked
// incomplete as [subgroupWriter.admit] would mark it, so it resets rather
// than FIN (§11.3.2). Deviation: §7.4 says a relay "MUST NOT reorder or drop
// objects received on a multi-object stream"; the relay drops such an Object
// rather than risk forwarding a duplicate it can no longer detect (§7.3). A
// Subgroup whose Object IDs are not consecutive (its Group split across
// Subgroups) has no unbroken run, so there a redundant copy resets too.
// Callers hold sg.Mu.
func (s *subgroupWriterSet) admitAgedOut(
	claim registry.Claim,
	hdr message.SubgroupHeader,
	objectID uint64,
	props []byte,
) bool {
	switch {
	case claim != registry.ClaimAgedOut, s.hasRun && objectID > s.runHi:
		return true
	case s.hasRun && (objectID == s.runLo || objectID == s.runHi ||
		s.unbroken && s.runLo < objectID && objectID < s.runHi):
		return false
	}
	for _, w := range s.writers {
		if w == nil {
			continue
		}
		v := w.sub.ForwardDecision(hdr.GroupID, objectID, hdr.SubgroupID, hdr.PublisherPriority, props)
		if v == registry.Forward {
			w.markIncomplete(moqt.StreamResetInternalError)
		} else {
			w.skip(v, objectID)
		}
	}
	return false
}

// resolveImplicitSubgroupID handles §11.3.1 SUBGROUP_ID_MODE 0b01 (Subgroup ID
// = first Object ID): it reads the first object and rewrites hdr to the
// explicit form. The returned pending object must be processed as the
// stream's first. Other modes return (nil, true).
//
// ok=false means the stream ended first; the caller just returns. A malformed
// first Object ends the track (§12.1).
func (h *sessionHandler) resolveImplicitSubgroupID(
	ctx context.Context,
	entry *registry.TrackEntry,
	stream *session.IncomingSubgroupStream,
	hdr *message.SubgroupHeader,
) (pending *message.SubgroupObject, ok bool) {
	if hdr.SubgroupIDMode != message.SubgroupIDImplicitFirstObject {
		return nil, true
	}
	if hdr.ReplayingSubgroup {
		// On a replay the first object need not be the subgroup's first,
		// so the implied ID is only as reliable as the sender.
		h.log.LogAttrs(ctx, slog.LevelDebug,
			"fanout: implicit-first-object Subgroup ID on a replay stream",
			slog.Uint64("group", hdr.GroupID))
	}
	// The header names the first Object's ID; its payload is left to the
	// fanout loop, which tracks it as arriving like any other.
	obj, err := stream.ReadObjectHeader()
	if err != nil {
		switch {
		case errors.Is(err, io.EOF):
		case errors.Is(err, session.ErrMalformedTrack):
			stream.Cancel(moqt.StreamResetMalformedTrack)
			h.endMalformedTrack(ctx, entry, h.sess, err)
		default:
			h.log.LogAttrs(ctx, slog.LevelDebug,
				"fanout: inbound stream ended before first-object Subgroup ID resolved",
				slog.String("err", err.Error()))
			// Stop a publisher still writing into a stream nobody reads.
			stream.Cancel(moqt.StreamResetInternalError)
		}
		return nil, false
	}
	hdr.SubgroupID = obj.ObjectIDDelta // first object: the delta IS the absolute ID
	hdr.SubgroupIDMode = message.SubgroupIDExplicit
	return obj, true
}

// A subgroup stream can arrive before the SUBSCRIBE_OK binding its Track Alias
// (§3.1.3). §3.1.3.1 lets the receiver "drop the data or buffer it
// briefly"; the relay leaves it unread for up to earlyAliasWait, then drops it.
//
// The deadline also breaks a flow-control deadlock: the bundled transports do
// not reserve connection credit for control streams (§3.1.3.1), so unread
// early data can hold back the SUBSCRIBE_OK itself. maxEarlyStreams caps the
// waiting streams per session; past it they are abandoned at once.
const (
	earlyAliasWait  = time.Second
	maxEarlyStreams = 32
)

// lateStreamWait bounds how long the relay waits for the streams an
// upstream's PUBLISH_DONE counts before it tells its subscribers. §9.9's
// subscriber "SHOULD set a timer of at least the larger of
// SUBGROUP_DELIVERY_TIMEOUT or OBJECT_DELIVERY_TIMEOUT", and "MAY discard
// subscription state earlier, at the cost of potentially not delivering some
// late objects": the relay takes the MAY, with a fixed bound, so that a
// publisher's long timeouts, or a counted stream reset before its header,
// cannot hold the subscribers' PUBLISH_DONE back longer.
const lateStreamWait = 5 * time.Second

// awaitLateStreams waits, once up's request stream has ended, until the
// relay has forwarded the streams up's PUBLISH_DONE counts, which come under
// its alias's binding, so that its subscribers get them before their own
// PUBLISH_DONE; lateStreamWait at most, or until up's session ends. A count
// the publisher was "unable to set" (§9.9) is not waited for, so the alias
// is released: a stream under it may as well be the next Track's, which the
// publisher may bind once the subscription's streams are closed (§3.1.3).
func awaitLateStreams(tracks *registry.TrackRegistry, up *registry.UpstreamSub, binding uint64) {
	done := up.PublishDone()
	if done == nil || done.StreamCount == math.MaxUint64 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), lateStreamWait)
	defer cancel()
	tracks.Streams(up.Session, binding).Await(ctx, done.StreamCount, up.Session.Done())
}

// testHookEarlyStreamWaiting, when set, runs as a subgroup stream starts
// waiting for its Track Alias, so a test can send the SUBSCRIBE_OK only once
// the stream is known to have arrived first.
var testHookEarlyStreamWaiting atomic.Pointer[func(alias uint64)]

// resolveInboundTrack returns what stream's Track Alias is bound to, waiting
// within the bounds above. An unresolved alias abandons the stream and reports
// false: EXCESSIVE_LOAD (§12.5) past maxEarlyStreams, else INTERNAL_ERROR.
func (h *sessionHandler) resolveInboundTrack(
	ctx context.Context,
	stream *session.IncomingSubgroupStream,
) (session.InboundTrack, bool) {
	if in, ok := stream.InboundTrack(); ok {
		return in, true
	}
	defer h.earlyStreams.Add(-1)
	if h.earlyStreams.Add(1) > maxEarlyStreams {
		h.log.LogAttrs(ctx, slog.LevelWarn, "fanout: too many streams waiting for their Track Alias",
			slog.Uint64("alias", stream.Header.TrackAlias))
		stream.Cancel(moqt.StreamResetExcessiveLoad)
		return session.InboundTrack{}, false
	}
	waitCtx, cancel := context.WithTimeout(ctx, earlyAliasWait)
	defer cancel()
	if hook := testHookEarlyStreamWaiting.Load(); hook != nil {
		(*hook)(stream.Header.TrackAlias)
	}
	in, ok := stream.AwaitInboundTrack(waitCtx)
	if !ok {
		h.log.LogAttrs(ctx, slog.LevelWarn, "fanout: Track Alias still unknown, abandoning stream",
			slog.Uint64("alias", stream.Header.TrackAlias))
		stream.Cancel(moqt.StreamResetInternalError)
	}
	return in, ok
}

// runFanout forwards one inbound subgroup stream to every downstream
// subscriber, remapping the Track Alias per subscriber.
//
// §7.3: inbound streams carrying the same (GroupID, SubgroupID) share one
// outbound writer per subscriber (§2.2: a Subgroup is not split across
// streams), and [registry.TrackEntry.ClaimDelivered] drops duplicate objects
// (§7.3) and ones an announced gap says do not exist (§2.1.2, §7.1). Each writer is a [subgroupWriter] goroutine behind a bounded queue.
// The inbound FIN-vs-reset reaches the outbound streams only when the last
// contributor leaves.
func (h *sessionHandler) runFanout(ctx context.Context, stream *session.IncomingSubgroupStream) {
	hdr := stream.Header

	in, ok := h.resolveInboundTrack(ctx, stream)
	if !ok {
		return // abandoned: the stream is reset, the session stays up
	}
	key := in.Key

	entry, ok := h.tracks.Get(key)
	if !ok {
		// The subscription ended after the alias was registered.
		h.log.LogAttrs(ctx, slog.LevelDebug, "fanout: track entry gone, dropping stream",
			slog.Uint64("alias", hdr.TrackAlias))
		stream.Cancel(moqt.StreamResetInternalError)
		return
	}
	// The upstream's PUBLISH_DONE ends it once this stream is forwarded (see
	// [awaitLateStreams]).
	tally := h.tracks.Streams(h.sess, in.Binding)
	tally.Taken()
	forwarded := sync.OnceFunc(tally.Forwarded)
	defer forwarded()

	// §11.3.1: a header without a Priority byte inherits the alias's
	// DEFAULT_PUBLISHER_PRIORITY (§10.4). Resolve it once so the cache, FETCH,
	// PRIORITY_FILTER and §5.1.2 scheduling see it; the outbound header still
	// omits the byte (see openWriterForSub for the exception).
	if !hdr.InlinePriority {
		hdr.PublisherPriority = in.DefaultPublisherPriority
	}

	// One TrackRef per stream: it allocates, and is reported per object.
	ref := h.trackRef(entry.FullName)

	// §10.3: a MAX_CACHE_DURATION of 0 limits only serving from the cache.
	var liveMaxAge time.Duration
	if in.HasMaxCacheDuration {
		liveMaxAge = in.MaxCacheDuration
	}

	// Everything below keys on hdr.SubgroupID, so resolve it first. pending is
	// the first Object, its header read and its payload not.
	pending, ok := h.resolveImplicitSubgroupID(ctx, entry, stream, &hdr)
	if !ok {
		return
	}

	// The Object this stream is part way through, which a FETCH or fill
	// covering it waits for (§3.2) rather than reporting unknown.
	flight := entry.NewInFlight()
	defer entry.ReleaseInFlight(flight)

	sgKey := registry.SubgroupKey{Group: hdr.GroupID, Subgroup: hdr.SubgroupID}
	sg, created := entry.AcquireSubgroup(sgKey, func() any {
		return &subgroupWriterSet{
			writers: make(map[*registry.DownstreamSub]*subgroupWriter),
			hdr:     hdr,
		}
	})
	set, _ := sg.Set.(*subgroupWriterSet)

	if created {
		// Under sg.Mu so a concurrent contributor's joiner scan can't
		// double-open. The stream is drained even with no subscribers, so its
		// Objects still reach the cache (§7.1) and any later joiner.
		initialSubs, gen := entry.CopyDownstreamWithGen()
		pubTimeouts := entry.DeliveryTimeouts()
		lowest, forwarded := entry.LowestForwarded(hdr.GroupID, hdr.SubgroupID)
		sg.Mu.Lock()
		set.gen = gen
		// The minimum, not an assignment: a contributor that joined the set
		// before this lock may already have forwarded a lower Object.
		if forwarded && (!set.forwarded || lowest < set.lowest) {
			set.lowest, set.forwarded = lowest, true
		}
		for _, sub := range initialSubs {
			h.openWriterForSub(ctx, set.hdr, sub, set.writers, pubTimeouts, ref)
		}
		sg.Mu.Unlock()
	}

	// This contributor's termination, applied outbound only if it is the last
	// to leave the Subgroup (§7.3).
	var (
		inboundReset     bool
		inboundResetCode = moqt.StreamResetCancelled
		// See [subgroupWriterSet.leave].
		covers    = !hdr.ReplayingSubgroup
		coverFrom uint64
	)
	defer func() {
		// Record the outcome before releasing, so the last contributor decides
		// FIN vs reset over all of them.
		sg.Mu.Lock()
		set.leave(inboundReset, inboundResetCode, covers, coverFrom)
		last := entry.ReleaseSubgroup(sgKey)
		if !last {
			ws := set.fedWriters()
			sg.Mu.Unlock()
			awaitStarted(ws)
			forwarded()
			return // other upstreams still feed this Subgroup — leave writers up.
		}
		reset, code := set.outcome()
		ws := make([]*subgroupWriter, 0, len(set.writers))
		for _, w := range set.writers {
			if w == nil {
				continue
			}
			wReset, wCode := reset, code
			// §11.3.2: a group now outside the subscription's range is
			// reset, not FIN'd.
			if !wReset && registry.GroupOutOfRange(hdr.GroupID, w.sub.GetFilter()) {
				wReset, wCode = true, moqt.StreamResetCancelled
			}
			w.close(wReset, wCode)
			ws = append(ws, w)
		}
		sg.Mu.Unlock()
		awaitStarted(ws)
		forwarded()
		joinWriters(ws)
	}()

	var (
		firstObj = true
		// last is the last Object read, which a FIN ends the Subgroup after.
		last *message.SubgroupObject
		// pos counts every Object read, dedup losers included: each is an
		// Object between its neighbours (§11.3.2).
		pos = inboundPos{src: stream}
		// terminalSeen: an EndOfGroup/EndOfTrack was read on this inbound
		// stream; any later object makes the track malformed (§11.3.2,
		// §12.1).
		terminalSeen bool
	)
	// malformed ends the track for an Object read from stream (§12.1); the
	// Object is neither cached nor forwarded.
	malformed := func(err error) {
		stream.Cancel(moqt.StreamResetMalformedTrack)
		inboundReset, inboundResetCode = true, moqt.StreamResetMalformedTrack
		h.endMalformedTrack(ctx, entry, h.sess, err)
	}

	// done releases this stream's note of the Object it was reading, outside
	// sg.Mu.
	done := func(id uint64, reading bool) {
		if reading {
			sg.Mu.Lock()
			set.doneReading(id)
			sg.Mu.Unlock()
		}
	}

	for {
		obj, err := pending, error(nil)
		pending = nil
		// heard is the set's opened count at the first header read for this
		// Object by any contributor; reading reports this stream noted it.
		var (
			heard    uint64
			reading  bool
			headerAt time.Time
		)
		if obj == nil {
			obj, err = stream.ReadObjectHeader()
		}
		if err == nil {
			headerAt = time.Now()
			loc := message.Location{Group: hdr.GroupID, Object: stream.ObjectID()}
			heard, reading = h.headerRead(ctx, entry, sg, set, flight, loc, ref), true
			err = stream.ReadObjectPayload(obj)
		}
		if err != nil {
			// Abandoned now, not after the teardown below, which can wait on
			// slow downstream writers.
			entry.EndInFlight(flight, nil)
			done(stream.ObjectID(), reading)
			inboundReset, inboundResetCode = h.inboundEnded(ctx, entry, stream, hdr, last, err)
			return
		}
		last = obj

		if terminalSeen {
			h.log.LogAttrs(ctx, slog.LevelDebug,
				"fanout: object after EndOfGroup/EndOfTrack — malformed track",
				slog.Uint64("group", hdr.GroupID), slog.Uint64("subgroup", hdr.SubgroupID))
			done(stream.ObjectID(), reading)
			malformed(fmt.Errorf("object after END_OF_GROUP / END_OF_TRACK in Group %d", hdr.GroupID))
			return
		}

		isTrueFirst := firstObj && !hdr.ReplayingSubgroup
		firstObj = false
		pos.seq++
		objectID := stream.ObjectID() // resolved by ReadObjectHeader (§11.3.1)
		if !covers {
			coverFrom, covers = objectID, true
		}

		// Whether or not this copy wins the dedup claim below; the next
		// iteration acts on it, so it can be set now.
		terminalSeen = obj.IsTerminal()

		// §7.3: the first upstream to deliver {GroupID, ObjectID} forwards it,
		// unless an announced gap says it does not exist (§2.1.2, §7.1). Outside
		// sg.Mu, so dedup losers never touch the writer set.
		info := registry.ObjectInfo{
			Group:    hdr.GroupID,
			Object:   objectID,
			Subgroup: hdr.SubgroupID,
			Priority: hdr.PublisherPriority,
			Status:   obj.ObjectStatus,
			Gaps:     message.ObjectPriorGaps(obj.Properties),
		}
		claim, err := entry.ClaimDelivered(info)
		if err != nil {
			done(objectID, reading)
			malformed(err)
			return
		}
		if claim == registry.ClaimRedundant {
			if err := recordRedundant(entry, info, &cache.CachedObject{
				GroupID:           hdr.GroupID,
				ObjectID:          objectID,
				SubgroupID:        hdr.SubgroupID,
				PublisherPriority: hdr.PublisherPriority,
				ForwardingPref:    cache.ForwardingSubgroup,
				Status:            obj.ObjectStatus,
				Properties:        obj.Properties,
				Payload:           obj.Payload,
			}); err != nil {
				done(objectID, reading)
				malformed(err)
				return
			}
			entry.EndInFlight(flight, nil)
			done(objectID, reading)
			continue // redundant copy already forwarded by a peer upstream.
		}

		// Under sg.Mu: joiner detection, writer open and publish are atomic
		// against other contributors and the last-contributor teardown.
		sg.Mu.Lock()
		if reading {
			set.doneReading(objectID)
		}
		if !set.admitAgedOut(claim, hdr, objectID, obj.Properties) {
			sg.Mu.Unlock()
			entry.EndInFlight(flight, nil)
			continue
		}

		// Counted after the dedup claim, so redundant copies don't count.
		entry.Traffic.Receive(uint64(len(obj.Payload)))
		tally.Objects.Add(1)
		h.metrics.ObjectReceived(
			ref,
			ReceivedObject{
				Name:       entry.FullName,
				Group:      hdr.GroupID,
				Object:     objectID,
				Subgroup:   hdr.SubgroupID,
				Status:     obj.ObjectStatus,
				HeaderAt:   headerAt,
				Properties: obj.Properties,
				Payload:    obj.Payload,
			},
		)

		cached := &cache.CachedObject{
			GroupID:           hdr.GroupID,
			ObjectID:          objectID,
			SubgroupID:        hdr.SubgroupID,
			PublisherPriority: hdr.PublisherPriority,
			ForwardingPref:    cache.ForwardingSubgroup,
			Status:            obj.ObjectStatus,
			Properties:        obj.Properties,
			Payload:           obj.Payload,

			MaxCacheDuration:    in.MaxCacheDuration,
			HasMaxCacheDuration: in.HasMaxCacheDuration,
		}
		entry.Cache.Put(cached)
		// Cached first, so a FETCH that registers after this finds it there.
		entry.EndInFlight(flight, cached)

		set.forward(entry, pos, hdr, objectID, obj, isTrueFirst, liveMaxAge, heard, headerAt)
		sg.Mu.Unlock()
	}
}

// headerRead handles a contributor's read of the header of the Object at loc:
// §3.1.4 has Largest Object advance on an Object's first byte, not its last.
// Serialised with AddDownstreamSnapshotLargest under sg.Mu, a new sub either
// saw the old Largest and is given a writer here (delivered live), or saw
// this Object as Largest and starts after it, its fill fetch stream (if any)
// waiting for the Object to arrive. It returns the opened count the Object's
// forward is limited to (see [subgroupWriterSet.noteHeader]).
func (h *sessionHandler) headerRead(
	ctx context.Context,
	entry *registry.TrackEntry,
	sg *registry.SharedSubgroup,
	set *subgroupWriterSet,
	flight *registry.InFlight,
	loc message.Location,
	ref TrackRef,
) uint64 {
	sg.Mu.Lock()
	defer sg.Mu.Unlock()
	var newSubs []*registry.DownstreamSub
	newSubs, set.gen = entry.UpdateLargestAndDetectNew(flight, loc,
		func(s *registry.DownstreamSub) bool { _, ok := set.writers[s]; return ok }, set.gen)
	for _, sub := range newSubs {
		h.openWriterForSub(ctx, set.hdr, sub, set.writers, entry.DeliveryTimeouts(), ref)
		if w := set.writers[sub]; w != nil {
			set.opened++
			w.seq = set.opened
		}
	}
	// Another contributor's scan can open writers before this Object is
	// forwarded; they are not its.
	return set.noteHeader(loc.Object, set.opened)
}

// objHeard is an Object contributors of a set are reading: the set's opened
// count at the first header read for it, and how many are reading it.
type objHeard struct {
	id, heard uint64
	readers   int
}

// noteHeader records that a contributor read the header of Object id while
// the set's opened count was heard, and returns the count at the first header
// read for it. The Object reached the relay then (§3.1.4), so whichever copy
// is forwarded goes only to writers open by that time; a sub that joined
// later saw it as Largest Object and its fill carries it. Callers hold sg.Mu.
func (s *subgroupWriterSet) noteHeader(id, heard uint64) uint64 {
	for i := range s.reading {
		if s.reading[i].id == id {
			s.reading[i].readers++
			return s.reading[i].heard
		}
	}
	s.reading = append(s.reading, objHeard{id: id, heard: heard, readers: 1})
	return heard
}

// doneReading records that a contributor is done with Object id, forwarded or
// not. Callers hold sg.Mu.
func (s *subgroupWriterSet) doneReading(id uint64) {
	for i := range s.reading {
		if s.reading[i].id == id {
			if s.reading[i].readers--; s.reading[i].readers == 0 {
				s.reading = slices.Delete(s.reading, i, i+1)
			}
			return
		}
	}
}

// forward hands obj, the Object at objectID of the Subgroup hdr names, read at
// pos, to every writer whose subscriber takes it. claimed reports that its
// contributor claims it starts the Subgroup (see [subgroupWriterSet.claimFirst]);
// maxCacheAge is [fwdObject.maxCacheAge]. Writers opened after the Object's
// header was read, when the set's opened count was heard, do not get it.
// headerAt is when its last header byte was read (§5.2). Callers hold sg.Mu.
func (s *subgroupWriterSet) forward(
	entry *registry.TrackEntry,
	pos inboundPos,
	hdr message.SubgroupHeader,
	objectID uint64,
	obj *message.SubgroupObject,
	claimed bool,
	maxCacheAge time.Duration,
	heard uint64,
	headerAt time.Time,
) {
	first := s.claimFirst(objectID, claimed)
	// §5.2: the first Object's Properties settle the publisher's timeouts for
	// the Subgroup.
	if first && s.pubTimeouts == nil {
		s.firstTimeouts = entry.DeliveryTimeouts().ApplyObjectProperties(obj.Properties)
		s.pubTimeouts = &s.firstTimeouts
	}

	// §3.3.1 filters run before enqueue, so a miss takes no queue slot.
	for _, w := range s.writers {
		if w == nil || w.seq > heard {
			continue
		}
		if take, follows := w.admit(pos, hdr, objectID, obj.Properties); take {
			w.publish(fwdObject{
				obj:         obj,
				absID:       objectID,
				first:       first,
				maxCacheAge: maxCacheAge,
				headerAt:    headerAt,
				follows:     follows,
				pubTimeouts: s.pubTimeouts,
			})
		}
	}
}

// inboundEnded handles err, which ended the reads of stream (whose header is
// hdr, and whose last Object read was last, nil if none), and reports whether
// the stream counts as reset, and with which code, for the Subgroup's FIN
// (§7.3).
func (h *sessionHandler) inboundEnded(
	ctx context.Context,
	entry *registry.TrackEntry,
	stream *session.IncomingSubgroupStream,
	hdr message.SubgroupHeader,
	last *message.SubgroupObject,
	err error,
) (reset bool, code moqt.StreamResetCode) {
	switch {
	case errors.Is(err, io.EOF):
		// Clean end of stream; the last contributor will FIN. It ends the
		// Subgroup after the last Object read (§12.1).
		if last == nil {
			return false, 0
		}
		err = entry.SubgroupEnded(registry.ObjectInfo{
			Group:    hdr.GroupID,
			Object:   stream.ObjectID(),
			Subgroup: hdr.SubgroupID,
			Priority: hdr.PublisherPriority,
			Status:   last.ObjectStatus,
		}, hdr.EndOfGroup)
		if err == nil {
			return false, 0
		}
	case errors.Is(err, context.Canceled):
		// The session is going away: reset, never FIN.
		return true, moqt.StreamResetCancelled
	case !errors.Is(err, session.ErrMalformedTrack):
		h.log.LogAttrs(ctx, slog.LevelDebug, "fanout: inbound ReadObject failed",
			slog.String("err", err.Error()))
		// An unparseable object leaves the publisher writing; stop it.
		stream.Cancel(moqt.StreamResetInternalError)
		return true, moqt.StreamResetCancelled
	}
	stream.Cancel(moqt.StreamResetMalformedTrack)
	h.endMalformedTrack(ctx, entry, h.sess, err)
	return true, moqt.StreamResetMalformedTrack
}

// openWriterForSub starts a subgroupWriter for sub and records it in writers
// (nil when sub is not Established, so it is not retried).
//
// No transport I/O here: callers hold sg.Mu, and a header write blocked on
// one subscriber's flow control would stall the whole subgroup. The writer
// opens its stream lazily, before the first object it forwards.
func (h *sessionHandler) openWriterForSub(
	ctx context.Context,
	hdr message.SubgroupHeader,
	sub *registry.DownstreamSub,
	writers map[*registry.DownstreamSub]*subgroupWriter,
	pubTimeouts message.DeliveryTimeouts,
	ref TrackRef,
) {
	if _, already := writers[sub]; already {
		return
	}
	if !sub.IsEstablished() {
		writers[sub] = nil
		return
	}
	subHdr := hdr
	subHdr.TrackAlias = sub.TrackAlias
	// A subscriber without Track Properties (§9.20.21) cannot inherit
	// DEFAULT_PUBLISHER_PRIORITY (§10.4), so the priority is written out.
	if !sub.IncludesProperties() {
		subHdr.InlinePriority = true
	}
	// cancelIO unblocks a writer wedged on a subscriber that stopped
	// reading (see [joinWriters]), and resets the open stream of one that
	// cancelled (§3.1.2).
	ioCtx, cancelIO := context.WithCancel(ctx)
	var inbox chan fwdObject
	var inboxDone chan struct{}
	if h.subgroupInboxes != nil {
		inbox = h.subgroupInboxes.get()
		inboxDone = make(chan struct{})
	} else {
		inbox = make(chan fwdObject, h.sendQueueSize)
	}
	w := &subgroupWriter{
		sub:                 sub,
		ctx:                 ioCtx,
		cancelIO:            cancelIO,
		unwatchSub:          context.AfterFunc(sub.Cancelled(), cancelIO),
		hdr:                 subHdr,
		inbox:               inbox,
		inboxDone:           inboxDone,
		inboxPool:           h.subgroupInboxes,
		done:                make(chan struct{}),
		started:             make(chan struct{}),
		log:                 h.log,
		metrics:             h.metrics,
		ref:                 ref,
		maxDropsBeforeReset: h.maxDropsBeforeReset,
		maxLag:              h.maxFanoutLag,
		// §5.2: kept apart, since the §10.1/§10.2 first-object override
		// applies to the publisher's half alone.
		pubTimeouts: pubTimeouts,
		subTimeouts: sub.GetDeliveryTimeouts(),
	}
	writers[sub] = w
	h.spawn(w.run)
}

// subgroupWriter is the per-subscriber writer goroutine: it drains an inbox
// onto outbound subgroup streams on the subscriber's session.
//
//   - An Object that is not the next Object resets the stream and opens a
//     fresh one (§11.3.2, see [isNextObject]).
//   - A clean inbound EOF FINs the stream; an inbound error resets it.
//   - A full inbox drops the object. An object that waited longer than
//     maxLag resets with TOO_FAR_BEHIND and terminates the subscription
//     (§12.5); the optional maxDropsBeforeReset cap does so with
//     EXCESSIVE_LOAD.
//   - An elapsed §5.2 delivery timeout resets only that stream with
//     DELIVERY_TIMEOUT; the subscription survives (§12.5).
type subgroupWriter struct {
	sub *registry.DownstreamSub
	// seq is the set's opened count when a joiner scan opened this writer, 0
	// for one opened with the set. An Object goes only to writers open by the
	// time its header was read: a sub that joined after that saw it as
	// Largest Object (§3.1.4), and its fill, not its subscription, carries it.
	seq uint64
	// ctx bounds every blocking stream operation; cancelIO resets the
	// in-flight stream, unwedging a writer blocked on a stalled subscriber.
	// The subscriber's cancellation calls it too (§3.1.2), until unwatchSub.
	ctx        context.Context
	cancelIO   context.CancelFunc
	unwatchSub func() bool
	hdr        message.SubgroupHeader          // template; TrackAlias already remapped
	out        *session.OutgoingSubgroupStream // nil until run opens it lazily
	unbridge   func() bool                     // stops the current stream's ctx→Cancel bridge
	inbox      chan fwdObject
	inboxDone  chan struct{}
	inboxPool  *subgroupInboxPool
	done       chan struct{}
	log        *slog.Logger
	metrics    Metrics
	// ref labels every Metrics call; built once, since it allocates.
	ref                 TrackRef
	maxDropsBeforeReset int
	maxLag              time.Duration
	// pubTimeouts and subTimeouts are the §5.2 delivery-timeout halves, resolved
	// per outbound stream; zero disables a dimension. run replaces
	// pubTimeouts with [fwdObject.pubTimeouts] once that is set.
	pubTimeouts message.DeliveryTimeouts
	subTimeouts message.DeliveryTimeouts

	// started is closed once run has reserved its first open (see
	// [subgroupWriter.openCounted]), or ended: what it writes then goes on a
	// stream its subscription counts (§9.9). fed is set
	// once an Object was enqueued; guarded by sg.Mu, which publish's callers
	// hold.
	started     chan struct{}
	startedOnce sync.Once
	fed         bool

	closeOnce        sync.Once
	dropsMu          sync.Mutex
	drops            int
	closed           bool                 // set under dropsMu inside close
	inboundReset     bool                 // set under dropsMu inside close
	inboundResetCode moqt.StreamResetCode // §12.5 reset code when inboundReset; set inside close
	// incomplete records that this subscription skipped an Object after its
	// Start Location (filter, Forward State 0, overflow, expiry, or an Object
	// dropped as aged out of the dedup window), so its streams end with a
	// reset, not a FIN (§11.3.2), with incompleteCode: EXCESSIVE_LOAD after any
	// overflow, else the first recorded (INTERNAL_ERROR for an aged-out drop,
	// else CANCELLED). Set under dropsMu.
	//
	// Interpretation: Objects published before the subscription joined count
	// as before its Start Location, so a joiner's stream may still FIN.
	incomplete     bool
	incompleteCode moqt.StreamResetCode
	// lastAdmitted is the last Object ID admit let through: a SkipBeforeStart
	// above it means the Start was raised past sent Objects; one below is a
	// straggler from another upstream. Only touched by admit, under sg.Mu.
	lastAdmitted uint64
	hasAdmitted  bool
	// lastPos is where the last Object admit let through was read, moved
	// past the filtered Objects read after it; zero once the relay drops
	// one. Only touched by admit and publish, under sg.Mu.
	lastPos inboundPos
	// withProps: the streams run opens set PROPERTIES (§11.3.1). Only
	// touched by run.
	withProps bool
}

// admit decides whether w takes the Object at objectID of the subgroup hdr
// names, read at pos, closing w when it will take none again. follows is
// [fwdObject.follows] for a taken Object.
func (w *subgroupWriter) admit(
	pos inboundPos,
	hdr message.SubgroupHeader,
	objectID uint64,
	props []byte,
) (take, follows bool) {
	follows = w.lastPos.src == pos.src && w.lastPos.seq+1 == pos.seq
	v := w.sub.ForwardDecision(hdr.GroupID, objectID, hdr.SubgroupID, hdr.PublisherPriority, props)
	if v == registry.Forward {
		w.lastAdmitted, w.hasAdmitted = objectID, true
		w.lastPos = pos
		return true, follows
	}
	w.skip(v, objectID)
	// §11.3.2: an Object that "did not pass the subscriber's filters" does
	// not separate the ones either side of it. Forward State is one of them
	// (§3.3.3).
	if follows {
		w.lastPos = pos
	}
	return false, false
}

// skip records that w omits the Object at objectID for verdict v, other than
// [registry.Forward], closing w when it will take none again.
func (w *subgroupWriter) skip(v registry.ForwardVerdict, objectID uint64) {
	switch v {
	case registry.SkipObject, registry.SkipPaused:
		// The stream stays open for later Objects, but the Subgroup is now
		// incomplete (§11.3.2).
		w.markIncomplete(moqt.StreamResetCancelled)
	case registry.SkipGroup, registry.SkipEnded:
		// No further Object will pass: reset once the queue is written
		// (§11.3.2), so a PUBLISH_DONE waiting on the streams can follow.
		w.close(true, moqt.StreamResetCancelled)
	case registry.SkipBeforeStart:
		// §11.3.2 allows a FIN after omitting these, unless a REQUEST_UPDATE
		// raised the Start past an admitted Object.
		if w.hasAdmitted && objectID > w.lastAdmitted {
			w.markIncomplete(moqt.StreamResetCancelled)
		}
	case registry.Forward:
	}
}

// markIncomplete sets subgroupWriter.incomplete; the first code recorded
// stands, except that EXCESSIVE_LOAD overrides.
func (w *subgroupWriter) markIncomplete(code moqt.StreamResetCode) {
	w.dropsMu.Lock()
	w.markIncompleteLocked(code)
	w.dropsMu.Unlock()
}

func (w *subgroupWriter) markIncompleteLocked(code moqt.StreamResetCode) {
	// The subscriber expects its own filter's omissions, not the relay's
	// load (§12.5).
	if !w.incomplete || code == moqt.StreamResetExcessiveLoad {
		w.incomplete = true
		w.incompleteCode = code
	}
}

// resetCode is incompleteCode when incomplete, else CANCELLED.
func (w *subgroupWriter) resetCode() moqt.StreamResetCode {
	w.dropsMu.Lock()
	defer w.dropsMu.Unlock()
	if w.incomplete {
		return w.incompleteCode
	}
	return moqt.StreamResetCancelled
}

// publish enqueues fwd without blocking, stamping its enqueue time for the
// lag check. On overflow the object is dropped, and past maxDropsBeforeReset
// the writer is closed in reset mode. It is a no-op after close. Callers hold
// sg.Mu.
func (w *subgroupWriter) publish(fwd fwdObject) {
	w.dropsMu.Lock()
	if w.closed {
		w.dropsMu.Unlock()
		return
	}
	fwd.enqueuedAt = time.Now()
	select {
	case w.inbox <- fwd:
		w.fed = true
		w.dropsMu.Unlock()
		w.sub.Output.Queue()
		w.metrics.ObjectForwarded(w.ref, w.hdr.SubgroupID)
	default:
		w.lastPos = inboundPos{}
		w.drops++
		w.markIncompleteLocked(moqt.StreamResetExcessiveLoad)
		drops := w.drops
		capped := w.maxDropsBeforeReset > 0 && w.drops > w.maxDropsBeforeReset
		w.dropsMu.Unlock()
		w.sub.Output.Drop()
		w.metrics.ObjectDropped(w.ref, w.hdr.SubgroupID)
		w.log.Debug("fanout: dropped object on full inbox", "sub_id", w.sub.ID, "drops", drops)
		if capped {
			w.log.Warn(
				"fanout: subscriber hit MaxDropsBeforeReset cap, terminating",
				"sub_id",
				w.sub.ID,
				"drops",
				drops,
			)
			w.close(true, moqt.StreamResetExcessiveLoad)
		}
	}
}

// lagging reports whether fwd waited in the queue longer than the §5.2 lag
// window allows.
func (w *subgroupWriter) lagging(fwd fwdObject) bool {
	return w.maxLag > 0 && time.Since(fwd.enqueuedAt) > w.maxLag
}

// expired reports whether fwd is older than its MAX_CACHE_DURATION (§10.3).
// Deviation: the age runs from when the relay finished reading the Object,
// not from "the beginning of the Object".
func expired(fwd fwdObject) bool {
	return fwd.maxCacheAge > 0 && time.Since(fwd.enqueuedAt) > fwd.maxCacheAge
}

// dropExpired handles an Object skipped by [subgroupWriter.expired]. A
// header-only stream may claim FIRST_OBJECT for it, so it is reset and the
// next Object opens a replay stream (§11.3.1).
func (w *subgroupWriter) dropExpired(hasWritten bool) {
	w.markIncomplete(moqt.StreamResetCancelled)
	if hasWritten || w.out == nil {
		return
	}
	if w.unbridge != nil {
		w.unbridge()
		w.unbridge = nil
	}
	w.closeOut(false, moqt.StreamResetCancelled)
}

// closeOut FINs or resets the current outbound stream and reports it closed
// to the subscription, whose PUBLISH_DONE waits on its streams (§9.9).
func (w *subgroupWriter) closeOut(fin bool, code moqt.StreamResetCode) {
	if w.out == nil {
		return
	}
	if fin {
		_ = w.out.Close()
	} else {
		w.out.Cancel(code)
	}
	w.dropOut()
}

// dropOut is closeOut for an outbound stream the session has already reset.
func (w *subgroupWriter) dropOut() {
	if w.out == nil {
		return
	}
	w.out = nil
	w.sub.StreamClosed()
}

// run drains the inbox onto outbound streams until close, then FINs or
// resets the stream from what close recorded. After a write failure it keeps
// draining, so publish never blocks.
func (w *subgroupWriter) run() {
	defer close(w.done)
	defer w.markStarted()
	defer w.releaseInbox()
	defer w.unwatchSub()

	var (
		prevID      uint64
		hasWritten  bool
		writeFailed bool
		// dropped: an Object was dropped since the last one written, so the
		// next is not known to follow it.
		dropped bool
	)
	w.withProps = w.hdr.Properties

	// reopen resets the current outbound stream (if any) and opens a fresh
	// one, for the lazy first open, after a §11.3.2 gap, and to carry Object
	// Properties the old header could not. first sets the §11.3.1
	// FIRST_OBJECT bit; otherwise the stream is a replay. All its blocking
	// I/O is bounded by w.ctx.
	reopen := func(first bool) bool {
		if w.unbridge != nil {
			w.unbridge()
			w.unbridge = nil
		}
		w.closeOut(false, w.resetCode())
		hdr := w.hdr
		hdr.Properties = w.withProps
		hdr.ReplayingSubgroup = !first
		if !first && hdr.SubgroupIDMode == message.SubgroupIDImplicitFirstObject {
			// A replay stream's first object would imply the wrong ID.
			hdr.SubgroupIDMode = message.SubgroupIDExplicit
		}
		fresh, err := w.openCounted(hdr)
		if err != nil {
			w.log.Debug("fanout: OpenSubgroup (reopen) failed",
				"sub_id", w.sub.ID, "err", err.Error())
			return false
		}
		// §5.2: WithDeliveryTimeouts returns a copy; the bridge must cancel it.
		fresh = fresh.WithDeliveryTimeouts(w.pubTimeouts, w.subTimeouts)
		w.out = fresh
		w.unbridge = context.AfterFunc(w.ctx, func() {
			fresh.Cancel(moqt.StreamResetCancelled)
		})
		hasWritten = false
		w.applyPriority()
		// §11.3.2: keep the new stream's header reliable across resets.
		w.out.MarkReliable()
		return true
	}
	defer func() {
		if w.unbridge != nil {
			w.unbridge()
		}
		// Guard: an unreported stream would hold PUBLISH_DONE forever (§9.9).
		w.closeOut(false, moqt.StreamResetCancelled)
	}()

	// failWrites latches this writer broken and stops contributors
	// enqueueing. Only close, under sg.Mu, ends normal draining.
	var writeFailedLatched bool
	failWrites := func() {
		writeFailed = true
		if !writeFailedLatched {
			writeFailedLatched = true
			w.dropsMu.Lock()
			w.closed = true
			w.dropsMu.Unlock()
		}
	}

	var lagExceeded bool
	queueMetrics, _ := w.metrics.(ObjectQueueMetrics)
	for fwd, ok := w.nextObject(); ok; fwd, ok = w.nextObject() {
		if queueMetrics != nil {
			queueMetrics.ObjectDequeued(w.ref, false, fwd.enqueuedAt, fwd.headerAt)
		}
		if w.lagging(fwd) {
			w.log.Warn("fanout: subscriber exceeded MaxFanoutLag, terminating",
				"sub_id", w.sub.ID, "lag", time.Since(fwd.enqueuedAt).String())
			lagExceeded = true
			break
		}

		if writeFailed {
			continue
		}

		// §5.2: the Subgroup's timeouts, for the streams reopen opens below.
		if fwd.pubTimeouts != nil {
			w.pubTimeouts = *fwd.pubTimeouts
		}

		cause, stale := w.reopenCause(fwd, prevID, hasWritten, dropped)

		// Lazy first open, off sg.Mu (see openWriterForSub).
		if w.out == nil {
			if !reopen(fwd.first) {
				failWrites()
				continue
			}
		}

		if stale {
			w.resetStream(cause)
			if !reopen(fwd.first) {
				failWrites()
				continue
			}
		}

		// §10.3: "MUST NOT start forwarding" an expired Object. Checked after
		// the open above, which can block.
		if expired(fwd) {
			w.dropExpired(hasWritten)
			dropped = true
			continue
		}

		// Re-encode ObjectIDDelta against this outbound stream (§11.3.1).
		out := *fwd.obj
		if !hasWritten {
			out.ObjectIDDelta = fwd.absID
		} else {
			out.ObjectIDDelta = fwd.absID - prevID - 1
		}
		// §5.2 measures OBJECT_DELIVERY_TIMEOUT from "the time at which the
		// last header byte" of the object was received.
		if err := w.out.WriteObjectReceivedAt(fwd.headerAt, &out); err != nil {
			// The stream is already reset with DELIVERY_TIMEOUT (§12.5);
			// resetting again would overwrite that code.
			if errors.Is(err, session.ErrDeliveryTimeout) {
				w.log.Debug("fanout: delivery timeout, abandoning subgroup stream",
					"sub_id", w.sub.ID, "group", w.hdr.GroupID,
					"subgroup", w.hdr.SubgroupID)
				w.resetStream(ResetCauseDeliveryTimeout)
				w.dropOut()
				failWrites()
				continue
			}
			w.log.Debug("fanout: WriteObject failed",
				"sub_id", w.sub.ID, "err", err.Error())
			w.resetStream(ResetCauseWriteError)
			w.closeOut(false, moqt.StreamResetInternalError)
			failWrites()
			continue
		}
		prevID = fwd.absID
		hasWritten = true
		dropped = false
		// Not marked reliable: §11.3.2 lets a relay keep the objects it
		// wrote across a reset (MAY), but this relay resets a subgroup for
		// lag and delivery timeouts, where delivering what was written
		// anyway, after the reset, is what the reset was to spare the
		// subscriber: on a way that cannot carry the track, the reliable
		// tails of abandoned groups would take the room of the groups
		// after them. The header stays reliable (reopen), as §11.3.2 says
		// it SHOULD.
	}

	w.finishStream(lagExceeded, writeFailed)
}

func (w *subgroupWriter) resetStream(cause ResetCause) {
	w.sub.Output.Reset()
	w.metrics.SubgroupStreamReset(w.ref, w.hdr.SubgroupID, cause)
}

// finishStream applies the terminal stream/reset state after the inbox drained.
func (w *subgroupWriter) finishStream(lagExceeded, writeFailed bool) {
	w.dropsMu.Lock()
	dropCapped := w.maxDropsBeforeReset > 0 && w.drops > w.maxDropsBeforeReset
	inboundReset := w.inboundReset
	inboundResetCode := w.inboundResetCode
	incomplete, incompleteCode := w.incomplete, w.incompleteCode
	w.dropsMu.Unlock()

	if lagExceeded || dropCapped {
		// Slow reader: reset and terminate the subscription. §12.5:
		// TOO_FAR_BEHIND for the lag window, EXCESSIVE_LOAD for the drop cap.
		resetCode := moqt.StreamResetTooFarBehind
		cause := ResetCauseTooFarBehind
		if dropCapped && !lagExceeded {
			resetCode = moqt.StreamResetExcessiveLoad
			cause = ResetCauseExcessiveLoad
		}
		w.sub.Output.SlowReset()
		w.metrics.SubscriptionResetSlowReader(w.ref, cause)
		// Refuse further enqueues; close still owns the drain boundary.
		w.dropsMu.Lock()
		w.closed = true
		w.dropsMu.Unlock()
		w.closeOut(false, resetCode)

		// Cancel the request stream so handleSubscribe unregisters the sub.
		// Only if this writer ended it: otherwise a PUBLISH_DONE may be under
		// way, and the reset could discard it.
		if w.sub.Terminate() && w.sub.Stream != nil {
			w.sub.Stream.CancelRead(uint64(resetCode))
			w.sub.Stream.CancelWrite(uint64(resetCode))
		}
		return
	}

	if writeFailed {
		return
	}

	if w.out == nil {
		return
	}

	if inboundReset {
		// §11.3.2: "A relay might immediately reset the corresponding
		// downstream stream".
		w.resetStream(ResetCauseInboundReset)
		w.closeOut(false, inboundResetCode)
		return
	}

	if incomplete {
		// §11.3.2: FIN only after "all objects in a Subgroup".
		w.closeOut(false, incompleteCode)
		return
	}

	w.closeOut(true, 0)
}

// reopenCause reports whether fwd needs a fresh outbound stream after one
// whose last Object is prevID, and why. §11.3.2: only "the next Object" may go
// on an existing stream. And the header is the first contributor's (§7.3), so
// a later one's Object Properties, which MUST be forwarded (§8.4), turn
// PROPERTIES on for this and every later stream.
func (w *subgroupWriter) reopenCause(
	fwd fwdObject,
	prevID uint64,
	hasWritten, dropped bool,
) (ResetCause, bool) {
	needProps := !w.withProps && len(fwd.obj.Properties) > 0
	if needProps {
		w.withProps = true
	}
	switch {
	case !hasWritten:
		return 0, false
	case needProps:
		return ResetCauseProperties, true
	case !isNextObject(fwd, prevID, dropped):
		return ResetCauseGap, true
	}
	return 0, false
}

// isNextObject reports whether fwd is "the next Object" (§11.3.2) on a stream
// whose last Object is prevID. Of the draft's ways to tell, the relay uses:
// the Object ID is one greater; fwd follows the last Object on its inbound
// stream; or its Prior Object ID Gap (§10.9) says the IDs between do not
// exist. Knowing from the cache or the subscriber's filters that they are in
// other Subgroups or filtered out is not used (a choice). A gap that also
// covers prevID says prevID no longer exists (§2.1.2), which shows nothing about
// the order.
func isNextObject(fwd fwdObject, prevID uint64, dropped bool) bool {
	if fwd.absID == prevID+1 {
		return true
	}
	if dropped || fwd.absID <= prevID {
		return false
	}
	if fwd.follows {
		return true
	}
	gap, ok := message.PriorObjectIDGap(fwd.obj.Properties)
	return ok && fwd.absID-gap == prevID+1
}

// openCounted opens a subgroup stream, counting it for the §9.9 Stream
// Count; it fails once the subscription has terminated. The writer has
// started once the open is reserved, or refused: the subscription's
// PUBLISH_DONE waits for a reserved open and counts it.
func (w *subgroupWriter) openCounted(hdr message.SubgroupHeader) (*session.OutgoingSubgroupStream, error) {
	begun := w.sub.BeginStream()
	w.markStarted()
	if !begun {
		return nil, errSubscriptionTerminated
	}
	out, err := w.sub.Session.OpenSubgroupContext(w.ctx, hdr)
	w.sub.EndStream(err == nil)
	return out, err
}

// applyPriority sets the §5.1.2 effective priority on the current outbound
// stream. It runs on each (re)open, so a SUBSCRIBER_PRIORITY change applies
// from the next stream.
func (w *subgroupWriter) applyPriority() {
	if w.out == nil {
		return
	}
	w.out.SetSendPriority(w.sub.EffectiveStreamPriority(
		w.hdr.PublisherPriority, w.hdr.GroupID, w.hdr.SubgroupID,
	))
}

// close stops admission, recording whether the writer ends its stream with
// a reset (and code) or a FIN. The first call wins. Queued objects are still
// written; a wedged writer is bounded by [joinWriters].
func (w *subgroupWriter) close(reset bool, code moqt.StreamResetCode) {
	w.closeOnce.Do(func() {
		w.dropsMu.Lock()
		w.closed = true
		w.inboundReset = reset
		w.inboundResetCode = code
		w.dropsMu.Unlock()
		if w.inboxDone != nil {
			close(w.inboxDone)
		} else {
			close(w.inbox)
		}
	})
}

// defaultWriterJoinTimeout bounds [joinWriters] when no MaxFanoutLag is
// configured.
const defaultWriterJoinTimeout = 5 * time.Second

// joinTimeout is the deadline for [joinWriters]: a healthy writer drains
// within MaxFanoutLag or terminates itself.
func (w *subgroupWriter) joinTimeout() time.Duration {
	if w.maxLag > 0 {
		return w.maxLag
	}
	return defaultWriterJoinTimeout
}

// markStarted closes started, once.
func (w *subgroupWriter) markStarted() {
	w.startedOnce.Do(func() {
		if w.started != nil {
			close(w.started)
		}
	})
}

// awaitStarted waits until each of ws has reserved its first open, or ended,
// one join timeout at most: each subscriber's stream is then counted for its
// PUBLISH_DONE (§9.9), which need not wait for another's to drain.
func awaitStarted(ws []*subgroupWriter) {
	if len(ws) == 0 {
		return
	}
	t := time.NewTimer(ws[0].joinTimeout())
	defer t.Stop()
	for _, w := range ws {
		if w.started == nil {
			continue
		}
		select {
		case <-w.started:
		case <-t.C:
			return
		}
	}
}

// joinWriters waits for every writer to finish after close. A writer wedged
// in a stream write never dequeues again, so at one shared deadline every
// still-running writer's I/O is cancelled: N stalled subscribers cost one
// timeout, not N.
func joinWriters(ws []*subgroupWriter) {
	if len(ws) == 0 {
		return
	}
	t := time.NewTimer(ws[0].joinTimeout()) // same handler config across ws
	defer t.Stop()
	for i, w := range ws {
		select {
		case <-w.done:
			continue
		case <-t.C:
			for _, u := range ws[i:] {
				select {
				case <-u.done:
					continue
				default:
				}
				u.log.Warn("fanout: writer did not finish draining, cancelling its stream I/O",
					"sub_id", u.sub.ID)
				u.cancelIO()
			}
			for _, u := range ws[i:] {
				<-u.done
			}
			return
		}
	}
}
