// watch_signs.go: a type whose watch has gone quiet is told apart from a type on
// which nothing changes.
//
// The API server sends a bookmark about once a minute on every watch it serves from
// its watch cache. A type whose watch has sent such a PERIODIC sign before, and from
// which nothing at all has come for longer than watchQuietLimit, is quiet: nobody can
// say that its stored objects are still the current ones. MayBeOld answers that for one
// answer, by the types the answer was made from. Nothing is refused, ended or asked
// again because of it.
//
// Every event is a sign, except an error: it says that this watch gives nothing more.
//
// # AN OPENED WATCH
//
// The first bookmark of a new watch comes only a minute later, so its opening counts as well,
// but only while the watch is open. It ends no silence, because what changed meanwhile is
// still to come on it. And a watch that is over before its first event has shown nothing: then
// the last sign is the one of before. client-go gives an opened watch also when nothing has
// answered (an empty one that is closed already: every try to connect was cut off or timed
// out), and the API server answers a position it no longer has with an opened watch and one
// error on it.
//
// A watch that streams the list anew (sendInitialEvents) is different: until the bookmark
// that ends the list, everything it sends goes into a store of the reflector's own, and
// reads still get what was there before. So neither its opening nor anything before that
// bookmark is a sign; the bookmark is. What remains: the bookmark is noted when it is
// received. The reflector then hands the whole list to the informer's queue at once, and
// until the queue has been worked off a type that was not quiet yet still gives what it had.
//
// # TYPES THAT HAVE NEVER SENT A PERIODIC SIGN
//
// The API server serves some types without a watch cache and sends no bookmarks on them,
// and every type is one of these for its first minute. That nothing comes on its watch says
// nothing then. So such a type is quiet when it has no open watch and its own last sign is
// longer ago than watchQuietLimit. What others are sent says nothing about it: they may have
// come back long before it. At the start the time runs from the type's first try to open a
// watch behind a finished list. A type whose first list still runs is left out: its reads go
// to the API server. The bookmark that ends a list is no periodic sign: it says nothing about
// later ones.
//
// An open watch is enough here, because it shows that the connection lives. When nothing has
// come on a connection for 30 s, client-go's HTTP/2 health check asks whether it is alive,
// and ends its watches with an error if no reply comes in 15 s. So a watch that has been open
// without a break for longer than watchQuietLimit has missed nothing, and there was nothing
// to report; when it then ends without an error, its end is a sign of its type as well. An API server
// that never sends bookmarks is not taken for a dead one in calm times. What this rests on:
// that the health check runs (HTTP/2) and that it is the API server that answers it.
//
// They cannot wait for a periodic sign that may never come. Such a silence of a type ends
//
//   - with an event of its own, or the bookmark that ends a list: a marker is sent behind it
//     (THE END);
//   - or when its own watch has been open without a break for longer than watchQuietLimit, for
//     the reason above. A type whose watch is over is waited for.
//
// # THE END
//
// What changed during the silence comes before the first periodic sign after it, on the
// same watch. So behind that sign the watch is given one event more, a marker: the
// deletion of an object that cannot exist. The informer carries it like any event, behind
// everything that came before it, to every listener, where the adapter keeps it from the
// consumer (handlerAdapter.OnDelete). The type stays quiet until
//
//  1. the marker has come out of every listener, so all that was missed is in the store
//     and every listener has been told;
//  2. the dep worker has done every event it had been given before the marker, those
//     put back for another try included (deps_watch.go);
//  3. for a rights type, the snapshot built from it is published (rightsPublished).
//
// Every periodic sign of a quiet type brings a marker, so one that is lost with its watch
// only costs the time to the next. There is no timer.
//
// # THE MOMENT
//
// The view knows the first moment at which another type can turn quiet, and an open stream
// wakes then (WatchSignNotes.Wait). A sign only moves such a moment away; whoever wakes too
// early finds nothing and takes the new one. Only a watch that is over before its first event
// brings it nearer; a stream finds that at its next heartbeat, a read at once. A sign and
// the look that starts a silence take turns under the lock, so either the sign comes first
// and the type stays awake, or the silence does and the sign is the first one after it.
//
// # LOCKS
//
// watchSignBook.mu is a leaf: nothing else is taken while it is held, and nothing is
// logged (unlock). It is taken under rw.mu where a type is registered, swapped or removed.
package cache

import (
	"context"
	"log/slog"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/util/watchlist"
)

// watchQuietLimit is Kubernetes' own figure for "no sign for too long": the bookmark
// period of the API server's watch cache (1 min) plus the 15 s it allows on top
// (k8s.io/apiserver cacher, DefaultEventFreshDuration).
const watchQuietLimit = time.Minute + 15*time.Second

// watchSignsClock is the clock of this file; nil is the real one. Tests only.
var watchSignsClock atomic.Pointer[func() time.Time]

var watchSignsBase = time.Now()

// watchSignsNow is the time since the process started, in ns (monotonic).
func watchSignsNow() int64 {
	if f := watchSignsClock.Load(); f != nil {
		return int64((*f)().Sub(watchSignsBase))
	}
	return int64(time.Since(watchSignsBase))
}

// watchSigns is what one informer copy has heard on its watches.
type watchSigns struct {
	gvr  schema.GroupVersionResource
	book *watchSignBook

	last     atomic.Int64 // watchSignsNow of the last event; before the first, of the first try
	periodic atomic.Bool  // a periodic sign has come
	quiet    atomic.Bool  // written under book.mu

	// Guarded by book.mu.
	inst    *storeInstance               // nil until the copy is the live one
	filled  bool                         // its first list is complete: reads come from the store
	watch   *signedWatch                 // its newest watch that is behind the list; nil: it is over
	common  bool                         // quiet without a periodic sign ever: ends as the types of that kind do
	round   uint64                       // numbers the silences: a marker of an older one ends nothing
	signed  bool                         // this silence has had the sign that ends it: only the rest is missing
	out     map[*handlerAdapter]struct{} // the listeners its marker has come out of
	allTold bool                         // that is all of them: only a rights snapshot may be missing
	endedAt uint64                       // book.turn at the last end
}

// signTypes is a set of types. Every answer depends on the rights types.
type signTypes struct {
	gvrs   map[schema.GroupVersionResource]struct{}
	rights bool // a rights type is among them
}

func (t *signTypes) add(gvr schema.GroupVersionResource) {
	if t.gvrs == nil {
		t.gvrs = map[schema.GroupVersionResource]struct{}{}
	}
	t.gvrs[gvr] = struct{}{}
	t.rights = t.rights || isTypedRBACGVR(gvr)
}

func (t signTypes) usedBy(dependsOn func(types map[schema.GroupVersionResource]struct{}) bool) bool {
	return len(t.gvrs) > 0 && (t.rights || dependsOn(t.gvrs))
}

// watchSignView is what a read needs, published whole.
type watchSignView struct {
	next  int64 // before this moment no other type can turn quiet, none is through, and no log line is due
	turn  uint64
	quiet signTypes
}

// watchSignBook holds the live copy's signs per type, for one watcher.
type watchSignBook struct {
	view atomic.Pointer[watchSignView]

	mu   sync.Mutex
	live map[schema.GroupVersionResource]*watchSigns
	turn uint64 // moves at every end of a silence

	wentQuiet, heardAgain signLine
	toLog                 []func() // written by unlock
}

// signLine gathers the types for the log lines of one kind. Watches that break together
// turn quiet over a minute, as their last signs came over one. So the first type gets its
// line at once, and those of the next watchQuietLimit share one.
type signLine struct {
	types []schema.GroupVersionResource // not in a line yet
	next  int64                         // no line before this moment
}

// logLocked hands the types gathered so far to unlock, or tells v when that is due.
func (b *watchSignBook) logLocked(msg string, l *signLine, now int64, v *watchSignView) {
	if len(l.types) == 0 {
		return
	}
	if now < l.next {
		v.next = min(v.next, l.next)
		return
	}
	attrs := []slog.Attr{slog.String("subsystem", "cache"), slog.Int("types", len(l.types)), slog.Int("quiet_now", len(v.quiet.gvrs))}
	if len(l.types) == 1 {
		attrs = append(attrs, slog.String("gvr", l.types[0].String()))
	}
	l.types, l.next = nil, now+int64(watchQuietLimit)
	// log-ctx-waiver: informer-event: the state of a watch; the request that looks at it first is not its cause
	b.toLog = append(b.toLog, func() { slog.LogAttrs(context.Background(), slog.LevelWarn, msg, attrs...) })
}

// unlock releases mu and then writes the log lines that are due.
func (b *watchSignBook) unlock() {
	lines := b.toLog
	b.toLog = nil
	b.mu.Unlock()
	for _, write := range lines {
		write()
	}
}

// liveWatchSigns is the book of the process's watcher (SetGlobal); nil without one.
var liveWatchSigns atomic.Pointer[watchSignBook]

func newWatchSignBook() *watchSignBook {
	b := &watchSignBook{live: map[schema.GroupVersionResource]*watchSigns{}}
	b.view.Store(&watchSignView{next: math.MaxInt64})
	return b
}

// ── the life of the state ────────────────────────────────────────────────────

// newSigns is the state of a new copy of gvr. It counts for reads once the copy is the
// live one (bindWatchSigns).
func (b *watchSignBook) newSigns(gvr schema.GroupVersionResource) *watchSigns {
	if b == nil {
		return nil
	}
	return &watchSigns{gvr: gvr, book: b}
}

// bindWatchSigns makes in's signs the ones of its type. A copy that replaces another
// takes over what is known of the TYPE: that it sends periodic signs, and that it is
// quiet, and of which kind. The silence then ends as it would have for the old copy.
func (b *watchSignBook) bindWatchSigns(in *storeInstance) {
	if b == nil || in.signs == nil {
		return
	}
	s, now := in.signs, watchSignsNow()
	b.mu.Lock()
	defer b.unlock()
	if old := b.live[in.gvr]; old != nil && old != s {
		s.endedAt = max(s.endedAt, old.endedAt)
		if s.last.Load() == 0 {
			s.last.Store(now) // its list has just ended, and its watch is about to be opened
		}
		if old.periodic.Load() {
			s.periodic.Store(true)
		}
		s.filled = s.filled || old.filled
		if old.quiet.Load() {
			s.quiet.Store(true)
			s.common = old.common && !s.periodic.Load()
			s.awaitSignLocked()
		}
	}
	s.inst = in
	b.live[in.gvr] = s
	b.reviewLocked(now)
}

// dropWatchSigns forgets gvr: its informer is removed.
func (b *watchSignBook) dropWatchSigns(gvr schema.GroupVersionResource) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.unlock()
	delete(b.live, gvr)
	b.reviewLocked(watchSignsNow())
}

func (b *watchSignBook) signsOf(gvr schema.GroupVersionResource) *watchSigns {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.live[gvr]
}

// ── the watch ────────────────────────────────────────────────────────────────

// signedDynamic is a dynamic client whose watches over all namespaces (or one) are
// listened to; the informers open no other. Every other call goes to the client as it is.
type signedDynamic struct {
	dynamic.Interface
	signs func(gvr schema.GroupVersionResource) *watchSigns
}

// watchedBy is dyn with the watches of one informer copy listened to by s.
func (s *watchSigns) watchedBy(dyn dynamic.Interface) dynamic.Interface {
	if s == nil || dyn == nil {
		return dyn
	}
	return signedDynamic{Interface: dyn, signs: func(schema.GroupVersionResource) *watchSigns { return s }}
}

// IsWatchListSemanticsUnSupported passes on what the client says of itself: client-go
// asks the outermost one.
func (d signedDynamic) IsWatchListSemanticsUnSupported() bool {
	return watchlist.DoesClientNotSupportWatchListSemantics(d.Interface)
}

func (d signedDynamic) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return signedResource{d.Interface.Resource(gvr), func() *watchSigns { return d.signs(gvr) }}
}

type signedResource struct {
	dynamic.NamespaceableResourceInterface
	signs func() *watchSigns
}

func (r signedResource) Namespace(ns string) dynamic.ResourceInterface {
	return signedNamespace{r.NamespaceableResourceInterface.Namespace(ns), r.signs}
}

type signedNamespace struct {
	dynamic.ResourceInterface
	signs func() *watchSigns
}

func (r signedNamespace) Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	s, lists := r.signs(), opts.SendInitialEvents != nil && *opts.SendInitialEvents
	if s != nil && !lists {
		s.tried()
	}
	w, err := r.ResourceInterface.Watch(ctx, opts)
	return listenTo(s, w, err, lists)
}

// listenTo listens to src. lists: src streams the list first.
func listenTo(s *watchSigns, src watch.Interface, err error, lists bool) (watch.Interface, error) {
	if err != nil || s == nil || src == nil {
		return src, err
	}
	w := &signedWatch{signs: s, src: src, lists: lists, out: make(chan watch.Event), stopCh: make(chan struct{})}
	if !lists {
		s.opened(w)
	}
	go w.pump()
	return w, nil
}

// signedWatch passes every event on in order, unchanged, after noting it. Behind a sign
// that can end a silence it adds a marker (see THE END).
type signedWatch struct {
	signs  *watchSigns
	src    watch.Interface
	lists  bool // the list is still being streamed; only pump uses it
	out    chan watch.Event
	stopCh chan struct{}
	once   sync.Once

	// Guarded by book.mu, set once the watch is behind the list.
	openedAt int64 // when it was opened, or its list ended
	over     bool
}

func (w *signedWatch) ResultChan() <-chan watch.Event { return w.out }

func (w *signedWatch) Stop() {
	w.once.Do(func() {
		close(w.stopCh)
		w.src.Stop()
	})
}

// watchSignHeardHookForTest runs between the noting of an event and its passing on, so a
// test can hold an event that has been heard and is not in the store. TEST-ONLY.
var watchSignHeardHookForTest atomic.Pointer[func(gvr schema.GroupVersionResource, ev watch.Event)]

func (w *signedWatch) pump() {
	defer close(w.out)
	defer func() {
		if !w.lists {
			w.signs.over(w, false)
		}
	}()
	for {
		select {
		case <-w.stopCh:
			return
		case ev, ok := <-w.src.ResultChan():
			if !ok {
				return
			}
			var round uint64
			switch listed := ev.Type == watch.Bookmark && isInitialEventsEndBookmark(ev.Object); {
			case !w.lists && ev.Type == watch.Error:
				w.signs.over(w, true)
			case !w.lists:
				round = w.signs.heard(ev)
			case listed:
				w.lists = false
				round = w.signs.heard(ev)
				w.signs.listed(w)
			}
			if h := watchSignHeardHookForTest.Load(); h != nil {
				(*h)(w.signs.gvr, ev)
			}
			if !w.pass(ev) || round != 0 && !w.pass(markerBehind(ev.Object, round)) {
				return
			}
		}
	}
}

func (w *signedWatch) pass(ev watch.Event) bool {
	select {
	case w.out <- ev:
		return true
	case <-w.stopCh:
		return false
	}
}

// tried notes that a watch is about to be opened behind a finished list: from now on
// reads come from the store, and the time runs.
func (s *watchSigns) tried() {
	b := s.book
	b.mu.Lock()
	defer b.unlock()
	if s.filled {
		return
	}
	now := watchSignsNow()
	s.filled = true
	if s.last.Load() == 0 {
		s.last.Store(now)
	}
	b.reviewLocked(now)
}

// opened notes that w was opened, one that goes on where the store is.
func (s *watchSigns) opened(w *signedWatch) {
	b := s.book
	b.mu.Lock()
	defer b.unlock()
	now := watchSignsNow()
	s.lookLocked(now)
	w.openedAt, s.watch = now, w
	if s.quiet.Load() && s.common {
		s.awaitSignLocked() // a marker that was lost with the watch before is waited for no longer
	}
	b.reviewLocked(now)
}

// listed notes that w has streamed the whole list, after the bookmark that says so was
// heard: from now on it is one like any other.
func (s *watchSigns) listed(w *signedWatch) {
	b := s.book
	b.mu.Lock()
	defer b.unlock()
	now := watchSignsNow()
	w.openedAt, s.watch, s.filled = now, w, true
	b.reviewLocked(now)
}

// over notes that such a watch gives nothing more; failed: it has said so with an error. If
// nothing came on it, nothing is left of its opening.
func (s *watchSigns) over(w *signedWatch, failed bool) {
	b := s.book
	b.mu.Lock()
	defer b.unlock()
	if w.over {
		return
	}
	w.over = true
	now := watchSignsNow()
	s.lookLocked(now)
	if s.watch == w {
		s.watch = nil
	}
	if !failed && !s.periodic.Load() && now > w.openedAt+int64(watchQuietLimit) {
		s.last.Store(now) // the connection has lived until now
	}
	b.reviewLocked(now)
}

// lookLocked begins the silences that are due, before what has come now counts: one nobody
// has read about yet is one all the same, and this is not everything that was missed.
func (s *watchSigns) lookLocked(now int64) {
	if now >= s.book.view.Load().next {
		s.book.reviewLocked(now)
	}
	if s.judgedLocked() && now >= s.dueLocked() {
		s.startLocked() // a copy that is not the live one is in no review
	}
}

// judgedLocked reports whether s can turn quiet as things are.
func (s *watchSigns) judgedLocked() bool {
	return s.periodic.Load() || s.filled && s.watch == nil
}

// dueLocked is the first moment that is too late for a sign of s. For a type without a
// periodic one it is that moment if its open watch were over by then (judgedLocked).
func (s *watchSigns) dueLocked() int64 {
	last := s.last.Load()
	if s.periodic.Load() && s.watch != nil {
		last = max(last, s.watch.openedAt)
	}
	return last + int64(watchQuietLimit) + 1
}

// livesFromLocked is the first moment at which the open watch of s shows that nothing is
// missing (see TYPES THAT HAVE NEVER SENT A PERIODIC SIGN).
func (s *watchSigns) livesFromLocked() int64 {
	if s.watch == nil || s.inst != nil && !s.inst.toldLive() {
		return math.MaxInt64 // a copy that has just replaced another still tells what it missed
	}
	return s.watch.openedAt + int64(watchQuietLimit) + 1
}

// heard notes one event, no error. When it is a sign that can end the silence of its type,
// it returns the number of the silence, for the marker; otherwise 0.
func (s *watchSigns) heard(ev watch.Event) (round uint64) {
	b := s.book
	b.mu.Lock()
	defer b.unlock()
	now := watchSignsNow()
	s.lookLocked(now)
	s.last.Store(now)
	if ev.Type != watch.Bookmark || isInitialEventsEndBookmark(ev.Object) {
		// One marker is enough, however many events follow; one that was lost with its
		// watch is made good by the next watch (opened).
		if s.quiet.Load() && s.common && (!s.signed || ev.Type == watch.Bookmark) && s.inst != nil && s.inst.toldLive() {
			s.signed = true
			return s.round
		}
		return 0
	}
	if s.periodic.Load() && !s.quiet.Load() {
		return 0
	}
	s.periodic.Store(true)
	if s.quiet.Load() {
		s.signed, s.common = true, false // it does send them: from now on it is judged by them
		// A copy that has just replaced another is still being told what it missed; its
		// next sign comes behind that.
		if s.inst != nil && s.inst.toldLive() {
			round = s.round
		}
	}
	b.reviewLocked(now)
	return round
}

// ── start and end ────────────────────────────────────────────────────────────

// startLocked begins a silence, or begins it again when the watch went quiet once more
// before the first one had ended.
func (s *watchSigns) startLocked() {
	if s.quiet.Load() && !s.signed {
		return
	}
	s.quiet.Store(true)
	s.common = !s.periodic.Load()
	s.awaitSignLocked()
}

func (s *watchSigns) awaitSignLocked() {
	s.round++
	s.signed, s.allTold, s.out = false, false, map[*handlerAdapter]struct{}{}
}

// reviewLocked looks at every type and publishes the view.
func (b *watchSignBook) reviewLocked(now int64) *watchSignView {
	for _, s := range b.live {
		if s.waitsLocked() && now >= s.livesFromLocked() {
			s.signed, s.allTold = true, true // signed: a silence that begins before the end is a new one
			s.endLocked()
		}
	}
	was, v := b.view.Load().quiet.gvrs, &watchSignView{next: math.MaxInt64, turn: b.turn}
	for gvr, s := range b.live {
		due := s.dueLocked()
		if s.judgedLocked() && now >= due {
			s.startLocked()
		}
		quiet := s.quiet.Load()
		// Of a type with an open watch and no periodic sign, it is the moment at which it
		// would turn quiet if that watch were over by then.
		if (s.periodic.Load() || s.filled) && (!quiet || s.signed) && due > now {
			v.next = min(v.next, due)
		}
		if s.waitsLocked() {
			v.next = min(v.next, s.livesFromLocked())
		}
		if quiet {
			v.quiet.add(gvr)
		}
		switch _, before := was[gvr]; {
		case quiet && !before:
			b.wentQuiet.types = append(b.wentQuiet.types, gvr)
		case before && !quiet:
			b.heardAgain.types = append(b.heardAgain.types, gvr)
		}
	}
	b.logLocked("cache.watch.quiet", &b.wentQuiet, now, v)
	b.logLocked("cache.watch.heard_again", &b.heardAgain, now, v)
	b.view.Store(v)
	return v
}

// waitsLocked reports whether s is quiet, has never sent a periodic sign, and no sign that ends it has come.
func (s *watchSigns) waitsLocked() bool { return s.quiet.Load() && s.common && !s.signed }

// watchSignsAt is the view as of now. When nothing new can be quiet, it is one clock read
// and one atomic load.
func (b *watchSignBook) watchSignsAt() *watchSignView {
	v := b.view.Load()
	if now := watchSignsNow(); now >= v.next {
		b.mu.Lock()
		defer b.unlock()
		// Every open stream wakes at this moment, and one look is enough for all.
		if v = b.view.Load(); now >= v.next {
			v = b.reviewLocked(now)
		}
	}
	return v
}

// toldLive reports whether the copy's listeners act on what they are told: a copy that
// was built as a replacement starts muted, and is told what it missed at its install.
func (in *storeInstance) toldLive() bool {
	if !in.startMuted.Load() {
		return true
	}
	select {
	case <-in.delivered:
		return true
	default:
		return false
	}
}

// ── the marker ───────────────────────────────────────────────────────────────

// watchMarkerName is a name no object can have: the API server refuses a "%" in it.
const watchMarkerName = "%end-of-a-silence"

// markerBehind is the event sent behind sign, a bookmark or an event. It has its kind and
// position, so the informer takes it as it takes any other, and it changes nothing in the
// store. The number of the silence travels as its generation.
func markerBehind(sign runtime.Object, round uint64) watch.Event {
	o := sign.DeepCopyObject()
	if acc, err := meta.Accessor(o); err == nil {
		acc.SetName(watchMarkerName)
		acc.SetNamespace("")
		acc.SetGeneration(int64(round))
	}
	return watch.Event{Type: watch.Deleted, Object: o}
}

// markerRound reports whether obj is a marker, and of which silence.
func markerRound(obj any) (round uint64, ok bool) {
	acc, err := meta.Accessor(obj)
	if err != nil || acc.GetName() != watchMarkerName {
		return 0, false
	}
	return uint64(acc.GetGeneration()), true
}

// watchMark is a marker that has come out of one listener.
type watchMark struct {
	at    *handlerAdapter
	round uint64
}

// reachedListener is called by the adapter of each listener. The dep handler only hands
// events on, so there the marker goes on through the worker's queue.
func (m *watchMark) reachedListener() {
	if m.at.name == depHandlerName {
		depWatchSingleton().submitWatchMark(m)
		return
	}
	m.through()
}

// through notes that this listener has acted on everything before the marker. With the
// last listener, that is everything that was missed.
func (m *watchMark) through() {
	s, listeners := m.at.inst.signs, m.at.inst.adaptersSnapshot()
	b := s.book
	b.mu.Lock()
	defer b.unlock()
	if !s.quiet.Load() || s.round != m.round {
		return
	}
	s.out[m.at] = struct{}{}
	for _, a := range listeners {
		if _, ok := s.out[a]; !ok {
			return
		}
	}
	s.allTold = true
	if s.endLocked() {
		b.reviewLocked(watchSignsNow())
	}
}

// endLocked ends the silence once every listener has been told, for a rights type not
// before the published rights hold it; rightsPublished then asks again. The dirty mark is
// set before the slot is taken and cleared before the snapshot is built, so this order
// cannot miss a rebuild (scheduleRBACRebuild). After an end, the caller looks at every type.
func (s *watchSigns) endLocked() (ended bool) {
	if !s.allTold || isTypedRBACGVR(s.gvr) && (rbacRebuildDirty.Load() || rbacRebuildLock.Load()) {
		return false
	}
	s.quiet.Store(false)
	s.common = false
	s.awaitSignLocked()
	s.book.turn++
	s.endedAt = s.book.turn
	return true
}

// rightsPublished is called when the published rights hold every event there was.
func (b *watchSignBook) rightsPublished() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.unlock()
	ended := false
	for _, gvr := range rbacTypedGVRs {
		if s := b.live[gvr]; s != nil {
			ended = s.endLocked() || ended
		}
	}
	if ended {
		b.reviewLocked(watchSignsNow())
	}
}

// ── what a read asks ─────────────────────────────────────────────────────────

// WatchSignTurn is the moment to hand to MayBeOld. Take it before anything is read for
// the answer.
func WatchSignTurn() uint64 {
	b := liveWatchSigns.Load()
	if b == nil {
		return 0
	}
	return b.view.Load().turn
}

// MayBeOld reports whether the answer stored under l1Key depends on a type that is
// quiet, or was at any time since turn: such an answer may have been read before what was
// missed came in. An answer of which it is not known what it depends on counts as
// depending on every type, and every answer depends on the rights types.
func MayBeOld(l1Key string, turn uint64) bool {
	return mayBeOld(turn, func(types map[schema.GroupVersionResource]struct{}) bool {
		return Deps().usesAny(l1Key, types)
	})
}

// ResolvedMayBeOld is MayBeOld for an answer made for one request and perhaps stored
// nowhere: ctx is the one it was resolved under, which holds what the resolve read.
func ResolvedMayBeOld(ctx context.Context, turn uint64) bool {
	return mayBeOld(turn, func(types map[schema.GroupVersionResource]struct{}) bool {
		if ctx == nil {
			return true
		}
		deps, _, ok := DepGenDepsFromContext(ctx)
		if !ok {
			return true
		}
		for _, dk := range deps {
			if _, hit := types[dk.GVR]; hit {
				return true
			}
		}
		return false
	})
}

func mayBeOld(turn uint64, dependsOn func(types map[schema.GroupVersionResource]struct{}) bool) bool {
	b := liveWatchSigns.Load()
	if b == nil {
		return false
	}
	v := b.watchSignsAt()
	return v.quiet.usedBy(dependsOn) || v.turn != turn && b.endedSince(turn).usedBy(dependsOn)
}

// endedSince is the types of which a silence has ended since turn.
func (b *watchSignBook) endedSince(turn uint64) (types signTypes) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for gvr, s := range b.live {
		if s.endedAt > turn {
			types.add(gvr)
		}
	}
	return types
}

// usesAny reports whether l1Key has an edge on one of types, or no whole record of its
// edges (as keyDepsComplete says).
func (d *DepTracker) usesAny(l1Key string, types map[schema.GroupVersionResource]struct{}) (found bool) {
	v, ok := d.reverse.Load(l1Key)
	if !ok {
		return true
	}
	if !d.keyDepsComplete(l1Key) {
		return true
	}
	v.(*depSet).deps.Range(func(k, _ any) bool {
		_, found = types[k.(DepKey).GVR]
		return !found
	})
	return found
}

// ── what an open page is told ────────────────────────────────────────────────

// WatchSignNotes says, for one open stream, which of its answers have started or
// stopped being ones that may be old: because a type is quiet, or because the renewal of the
// answer keeps failing (failed_renewal.go). An answer for which both are true is over when the
// last of them is. One goroutine uses it.
type WatchSignNotes struct {
	book *watchSignBook
	keys map[string]struct{}
	turn uint64              // of the last call
	next int64               // the view's, at the last call
	told map[string]struct{} // the page has been told that this answer may be old, and not yet that this is over
	// moved are the keys armed since the last call: the page was told at that turn to read them.
	moved map[string]uint64

	take    func() map[string]bool // the stream's TakeRenewals; nil: none
	looked  bool                   // every key has been looked at once
	failing map[string]struct{}    // the keys whose renewal kept failing at the last look
	asked   map[string]uint64      // the last question for each key that this page was told to read for
	// renewals is what take has given since the last call: the keys to look at again; true:
	// the state has ended since.
	renewals map[string]bool
}

// NewWatchSignNotes starts the notes of a stream armed with keys, which it may change
// (Move). told are those of them of which the page holds an answer that said it may be old.
func NewWatchSignNotes(keys, told map[string]struct{}) *WatchSignNotes {
	return &WatchSignNotes{book: liveWatchSigns.Load(), keys: keys, turn: WatchSignTurn(), next: math.MaxInt64, told: told, moved: map[string]uint64{},
		failing: map[string]struct{}{}, asked: map[string]uint64{}, renewals: map[string]bool{}}
}

// With has the notes learn from stream whose renewal begins to fail, or no longer does.
func (n *WatchSignNotes) With(stream RefreshStream) *WatchSignNotes {
	n.take = stream.TakeRenewals
	return n
}

// view is what is known of the types now. Without a book no type is ever quiet.
func (n *WatchSignNotes) view() *watchSignView {
	if n.book == nil {
		return &watchSignView{turn: n.turn, next: math.MaxInt64}
	}
	return n.book.watchSignsAt()
}

// learn takes over what the stream has kept. Call it before the state of a key is read: what
// moves after that wakes the stream again.
func (n *WatchSignNotes) learn() {
	if n.take == nil {
		return
	}
	for k, over := range n.take() {
		n.renewals[k] = n.renewals[k] || over
	}
}

// look reads whether the renewal of k keeps failing, and whether there is a question for the
// page that this stream has not told it yet. The caller tells the page.
func (n *WatchSignNotes) look(k string) (failing, ask bool) {
	if q := renewalQuestion(k); q != 0 && n.asked[k] != q {
		n.asked[k], ask = q, true
	}
	if failing = renewalFails(k); failing {
		n.failing[k] = struct{}{}
	} else {
		delete(n.failing, k)
	}
	return failing, ask
}

// toRead notes that the page is about to be told to read k again for another reason than one
// of these. What it reads then says itself whether it may be old.
func (n *WatchSignNotes) toRead(k string, v *watchSignView) {
	delete(n.renewals, k)
	if failing, _ := n.look(k); failing || v.quiet.usedBy(func(types map[schema.GroupVersionResource]struct{}) bool { return Deps().usesAny(k, types) }) {
		n.told[k] = struct{}{}
	}
}

// Move notes that the stream is armed on the keys arm in addition, and on those of disarm no
// more. Call it before the page is told to read the parts of arm again: what it reads then
// says itself whether it may be old, so nothing is due for that.
func (n *WatchSignNotes) Move(arm, disarm []string) {
	n.learn()
	for _, k := range disarm {
		delete(n.told, k)
		delete(n.moved, k)
		delete(n.failing, k)
		delete(n.asked, k)
		delete(n.renewals, k)
	}
	if len(arm) == 0 {
		return
	}
	v := n.view()
	for _, k := range arm {
		n.toRead(k, v)
		n.moved[k] = v.turn
	}
}

// Telling notes that the page is about to be told of a change of k. When the write that
// changed the answer, or its removal, has ended the failing of its renewal, this frame says
// that too. Call it before the frame is written.
func (n *WatchSignNotes) Telling(k string) {
	n.learn()
	if _, failed := n.failing[k]; failed {
		delete(n.told, k)
	} else if _, moved := n.renewals[k]; !moved {
		return
	}
	n.toRead(k, n.view())
}

// Wait is how long after the last Due, as far as is known now, no other answer can turn into
// one that may be old because of a type, and no silence can end by an open watch alone. What
// only becomes known later, as when a watch is over, is found at the next heartbeat of the
// stream. Of a renewal the stream is told (RefreshStream.Renewals).
func (n *WatchSignNotes) Wait() time.Duration { return time.Duration(n.next - watchSignsNow()) }

// Due returns the keys the page has to read again now: one that may be old since the
// last call, one that no longer may be, one for which both happened in between, and one that
// it has to be asked to read so that a person tries to renew it (failed_renewal.go).
func (n *WatchSignNotes) Due() []string {
	n.learn()
	v := n.view()
	n.next = v.next
	if n.looked && len(n.renewals) == 0 && len(v.quiet.gvrs) == 0 && v.turn == n.turn && len(n.told) == 0 {
		return nil
	}
	var ended signTypes
	if v.turn != n.turn {
		ended = n.book.endedSince(n.turn)
	}
	var due []string
	for k := range n.keys {
		uses := func(types map[schema.GroupVersionResource]struct{}) bool { return Deps().usesAny(k, types) }
		// Only a key of which the stream was told is looked at again: when a write that has a
		// frame of its own ends the failing, that frame is on its way (Telling).
		renewed, moved := n.renewals[k]
		_, failing := n.failing[k]
		ask := false
		if moved || !n.looked {
			failing, ask = n.look(k)
		}
		old := failing || v.quiet.usedBy(uses)
		_, told := n.told[k]
		over := ended
		if turn, ok := n.moved[k]; ok && n.book != nil {
			over = n.book.endedSince(turn)
		}
		if ask || old != told || !old && (renewed || over.usedBy(uses)) {
			due = append(due, k)
		}
		if old {
			n.told[k] = struct{}{}
		} else {
			delete(n.told, k)
		}
	}
	n.turn = v.turn
	n.looked = true
	clear(n.moved)
	clear(n.renewals)
	sort.Strings(due)
	return due
}
