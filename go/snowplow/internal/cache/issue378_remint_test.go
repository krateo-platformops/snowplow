package cache

// issue378_remint_test.go — #378 P1 (brief issuecomment-5990884686): the store
// half of the zero-cold-navigation fix for warm cells reaching the 24h C5 cap.
//
// The 24h cap stays HARD (owner Q1). What changes is WHO resets a cell's birth:
// the refresher's terminal write (ReplaceIfGenRefresh) re-mints a resident cell
// whose BornAt age is inside the lead window [maxAge-L, maxAge), L = min(TTL,
// maxAge/2), so a cell the refresher keeps body-fresh never reaches the cap
// under a customer. Every other write inherits BornAt.
//
// Every arm here ages cells by REAL elapse under short store bounds; none uses
// SetBornAtForTest to put a cell past the cap. New store surface is reached
// through an interface assertion / the stat map, so this file compiles on the
// parent and its RED there is a runtime failure that names the missing piece.
//
// ARMS
//   D1  detector reads non-zero DURING the defect: K=3 classes × M=4 warm cells
//       cross the cap with no re-mint; 12 customer GETs → evict_max_age_warm_
//       customer_total Δ=12 and oldest_warm_born_age_seconds > maxAge.
//   D2  discrimination: a COLD past-cap cell evicted by a customer GET moves
//       evict_max_age_total only; a warm past-cap cell read by GetNoTouch moves
//       only …_internal_total; a warm body-expired cell read by a customer moves
//       evict_ttl_warm_customer_total.
//   F2c every non-refresher write method (enumerated by reflection) of a
//       resident in-window cell INHERITS BornAt; only ReplaceIfGenRefresh resets.
//   F4a no amplification over ≥4 reaper ticks: 2,000 boot-born cells × 3
//       classes; real resolves equal the same harness with the window predicate
//       forced false (the RefreshFunc writes through ReplaceIfGen — the
//       window-false twin — a seam that lives only in this file). Exactly one
//       BornAt reset per cell.
//   F4b #375 carried: a dep moves mid-resolve during an in-window refresh; the
//       re-mint is accepted with a fresh BornAt AND remarked; the follow-up
//       refresh inherits the new BornAt.

import (
	"context"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// r378RefreshPutter is the #378 refresher-terminal carrier
// (ResolvedCacheStore.replaceIfGenRefresh, resolved.go). It is reached through
// an interface so the arm was RED, not a compile failure, on a tree without
// the method; it exists now, and losing it reads as the #378 RED below.
type r378RefreshPutter interface {
	replaceIfGenRefresh(ctx context.Context, key string, entry *ResolvedEntry, capturedGen uint64) PutOutcome
}

func r378RefreshPut(t testing.TB, c *ResolvedCacheStore) func(context.Context, string, *ResolvedEntry, uint64) bool {
	t.Helper()
	rp, ok := any(c).(r378RefreshPutter)
	if !ok {
		t.Fatalf("#378 RED: *ResolvedCacheStore has no replaceIfGenRefresh — the refresher terminal has no re-mint carrier, " +
			"so a warm cell the refresher keeps body-fresh still reaches the C5 cap under a customer")
	}
	return func(ctx context.Context, key string, entry *ResolvedEntry, gen uint64) bool {
		return rp.replaceIfGenRefresh(ctx, key, entry, gen).Stored()
	}
}

// r378Stat reads one snowplow_resolved_cache stat; an absent stat is RED.
func r378Stat(t testing.TB, c *ResolvedCacheStore, name string) int64 {
	t.Helper()
	m := resolvedCacheStatsByStatOf(c.Stats())
	v, ok := m[name]
	if !ok {
		t.Fatalf("#378 RED: snowplow_resolved_cache has no stat %q (evict_max_age_total=%d evict_ttl_total=%d — "+
			"the defect is there but nothing names it)", name, m["evict_max_age_total"], m["evict_ttl_total"])
	}
	return v
}

// r378StoreClock installs a virtual store clock (ResolvedCacheStore.clock, #930)
// on c for the rest of the test. #1166: D1, D2 and F2c used to sleep through
// their windows (≈ 12 s of real time); every stamp they put and every age they
// read is the store's, so they now age their cells on this clock, at exact
// instants.
func r378StoreClock(t *testing.T, c *ResolvedCacheStore) *r378Clock {
	t.Helper()
	clk := &r378Clock{at: time.Unix(1_700_000_000, 0)}
	t.Cleanup(c.SetClockForTest(clk.now))
	return clk
}

// TestIssue378_D1_WarmCustomerMaxAgeEvict_ReadsNonZeroDuringDefect — K=3 × M=4.
func TestIssue378_D1_WarmCustomerMaxAgeEvict_ReadsNonZeroDuringDefect(t *testing.T) {
	// #1233: this test writes the store under a complete snapshot.
	CompleteRBACSnapshotForTest(t)
	const maxAge = 3 * time.Second
	c := newResolvedCache(0, 0, 30*time.Second)
	c.maxEntryAge = maxAge
	clk := r378StoreClock(t, c)
	var keys []string
	for _, class := range []string{"restactions", "widgets", CacheEntryClassRAFullList} {
		for m := 0; m < 4; m++ {
			in := ResolvedKeyInputs{CacheEntryClass: class, Namespace: "d1", Name: class + "-" + string(rune('a'+m))}
			k := ComputeKey(in)
			c.put(k, &ResolvedEntry{RawJSON: []byte(`{"d1":1}`), Inputs: &in})
			keys = append(keys, k)
		}
	}
	t0 := clk.now()
	// Customer traffic keeps every cell warm across its lifetime.
	clk.set(t0.Add(1500 * time.Millisecond))
	for _, k := range keys {
		if _, ok := c.Get(k); !ok {
			t.Fatalf("SETUP: %s must still be served before the cap", k)
		}
	}
	// Cross the cap on the store clock (lifetime is whole seconds: > maxAge needs ≥ maxAge+1s).
	clk.set(t0.Add(maxAge + 1200*time.Millisecond))
	c.reapPastMaxEntryAge()
	if got := c.Stats().WarmPastMaxAge; got != 12 {
		t.Fatalf("SETUP: the reaper must keep all 12 warm past-cap cells (C3), warm_past_max_age=%d", got)
	}
	if got := r378Stat(t, c, "oldest_warm_born_age_seconds"); got <= int64(maxAge.Seconds()) {
		t.Fatalf("#378 D1 RED: oldest_warm_born_age_seconds=%d, want > maxAge=%v while 12 warm cells are past the cap", got, maxAge)
	}
	cust0 := r378Stat(t, c, "evict_max_age_warm_customer_total")
	int0 := r378Stat(t, c, "evict_max_age_warm_internal_total")
	age0 := c.Stats().EvictMaxAgeTotal
	for _, k := range keys {
		if _, ok := c.Get(k); ok {
			t.Fatalf("SETUP: a past-cap cell must be evicted on read (the hard cap); %s was served", k)
		}
	}
	if d := r378Stat(t, c, "evict_max_age_warm_customer_total") - cust0; d != 12 {
		t.Fatalf("#378 D1 RED: 12 warm cells were max-age-evicted under customer GETs (cold navigations), "+
			"evict_max_age_warm_customer_total Δ=%d, want 12", d)
	}
	if d := r378Stat(t, c, "evict_max_age_warm_internal_total") - int0; d != 0 {
		t.Fatalf("#378 D1: customer GETs moved the internal counter by %d", d)
	}
	if d := c.Stats().EvictMaxAgeTotal - age0; d != 12 {
		t.Fatalf("#378 D1: evict_max_age_total Δ=%d, want 12 (the existing counter is unchanged)", d)
	}
}

// TestIssue378_D2_Discrimination — cold vs warm, customer vs internal, maxAge vs TTL.
func TestIssue378_D2_Discrimination(t *testing.T) {
	// #1233: this test writes the store under a complete snapshot.
	CompleteRBACSnapshotForTest(t)
	const ttl, maxAge = 2 * time.Second, 3 * time.Second
	c := newResolvedCache(0, 0, ttl)
	c.maxEntryAge = maxAge
	clk := r378StoreClock(t, c)
	key := func(n string) string {
		return ComputeKey(ResolvedKeyInputs{CacheEntryClass: "widgets", Name: "d2-" + n})
	}
	in := func(n string) *ResolvedKeyInputs {
		return &ResolvedKeyInputs{CacheEntryClass: "widgets", Name: "d2-" + n}
	}
	cold, seeded, warm, ttlWarm := key("cold"), key("seeded"), key("warm"), key("ttl")
	c.put(cold, &ResolvedEntry{RawJSON: []byte(`1`), Inputs: in("cold")})
	c.put(seeded, &ResolvedEntry{RawJSON: []byte(`1`), Inputs: in("seeded"), SeededAtBoot: true})
	c.put(warm, &ResolvedEntry{RawJSON: []byte(`1`), Inputs: in("warm")})
	c.put(ttlWarm, &ResolvedEntry{RawJSON: []byte(`1`), Inputs: in("ttl")})
	t0 := clk.now()

	clk.set(t0.Add(1200 * time.Millisecond))
	if _, ok := c.Get(warm); !ok {
		t.Fatal("SETUP: warm must be served")
	}
	if _, ok := c.Get(ttlWarm); !ok {
		t.Fatal("SETUP: ttl must be served")
	}

	// (c) a WARM customer-read cell whose BODY expired: evict_ttl_warm_customer_total.
	clk.set(t0.Add(2300 * time.Millisecond))
	ttlW0 := r378Stat(t, c, "evict_ttl_warm_customer_total")
	ttl0 := c.Stats().EvictTTLTotal
	if _, ok := c.Get(ttlWarm); ok {
		t.Fatal("SETUP: a body past its TTL must be evicted on read")
	}
	if d := r378Stat(t, c, "evict_ttl_warm_customer_total") - ttlW0; d != 1 {
		t.Fatalf("#378 D2 RED: a warm cell TTL-evicted under a customer GET moved evict_ttl_warm_customer_total by %d, want 1", d)
	}
	if d := c.Stats().EvictTTLTotal - ttl0; d != 1 {
		t.Fatalf("#378 D2: evict_ttl_total Δ=%d, want 1", d)
	}
	// Keep the three max-age arms body-fresh (a plain gen-guarded REPLACE inherits
	// BornAt and lastRead), and re-read `warm` so it stays customer-warm.
	for name, k := range map[string]string{"cold": cold, "seeded": seeded, "warm": warm} {
		e := &ResolvedEntry{RawJSON: []byte(`2`), Inputs: in(name), SeededAtBoot: k == seeded}
		if !c.replaceIfGen(context.Background(), k, e, c.CaptureGen(k)) {
			t.Fatalf("SETUP: refresh-style re-Put of %s refused", name)
		}
	}
	if _, ok := c.Get(warm); !ok {
		t.Fatal("SETUP: warm must be served after its re-Put")
	}

	clk.set(t0.Add(maxAge + 300*time.Millisecond))
	cust0 := r378Stat(t, c, "evict_max_age_warm_customer_total")
	int0 := r378Stat(t, c, "evict_max_age_warm_internal_total")
	age0 := c.Stats().EvictMaxAgeTotal

	// (a) COLD past-cap cell, customer GET: evict_max_age_total only.
	if _, ok := c.Get(cold); ok {
		t.Fatal("SETUP: cold past-cap cell must be evicted")
	}
	if d := r378Stat(t, c, "evict_max_age_warm_customer_total") - cust0; d != 0 {
		t.Fatalf("#378 D2 RED: a COLD past-cap cell moved the warm-customer counter by %d — the P5 trigger would fire on a cell nobody browses", d)
	}
	if d := c.Stats().EvictMaxAgeTotal - age0; d != 1 {
		t.Fatalf("#378 D2: cold evict moved evict_max_age_total by %d, want 1", d)
	}

	// (b) WARM (seeded) past-cap cell, INTERNAL read: …_internal_total only.
	if _, ok := c.GetNoTouch(seeded); ok {
		t.Fatal("SETUP: seeded past-cap cell must be evicted on GetNoTouch (the internal orphan backstop)")
	}
	if d := r378Stat(t, c, "evict_max_age_warm_internal_total") - int0; d != 1 {
		t.Fatalf("#378 D2 RED: a warm past-cap cell evicted by GetNoTouch moved …_internal_total by %d, want 1", d)
	}
	if d := r378Stat(t, c, "evict_max_age_warm_customer_total") - cust0; d != 0 {
		t.Fatalf("#378 D2 RED: an INTERNAL read moved the customer counter by %d", d)
	}

	// Positive control: a WARM past-cap cell, customer GET → the P5 trigger.
	if _, ok := c.Get(warm); ok {
		t.Fatal("SETUP: warm past-cap cell must be evicted")
	}
	if d := r378Stat(t, c, "evict_max_age_warm_customer_total") - cust0; d != 1 {
		t.Fatalf("#378 D2 RED: a warm past-cap customer GET moved the warm-customer counter by %d, want 1", d)
	}
	if d := c.Stats().EvictMaxAgeTotal - age0; d != 3 {
		t.Fatalf("#378 D2: evict_max_age_total Δ=%d over the three past-cap arms, want 3 (unchanged semantics)", d)
	}
}

// r378SynthArgs builds the argument list for a store write method m on key (the
// arm-9 synthesis, extended to every Put*/Replace* shape).
func r378SynthArgs(t *testing.T, c *ResolvedCacheStore, m reflect.Method, key string, in ResolvedKeyInputs) ([]reflect.Value, bool) {
	t.Helper()
	ctxType := reflect.TypeOf((*context.Context)(nil)).Elem()
	mt := m.Type
	args := []reflect.Value{reflect.ValueOf(c)}
	for j := 1; j < mt.NumIn(); j++ {
		pt := mt.In(j)
		switch {
		case pt == ctxType:
			args = append(args, reflect.ValueOf(context.Background()))
		case pt.Kind() == reflect.String:
			args = append(args, reflect.ValueOf(key))
		case pt == reflect.TypeOf(&ResolvedEntry{}):
			inCopy := in
			args = append(args, reflect.ValueOf(&ResolvedEntry{RawJSON: []byte(`{"v":"rewrite"}`), Inputs: &inCopy}))
		case pt.Kind() == reflect.Uint64:
			args = append(args, reflect.ValueOf(c.CaptureGen(key)))
		case pt == reflect.TypeOf(ResolvedKeyInputs{}):
			args = append(args, reflect.ValueOf(in))
		case pt == reflect.TypeOf(map[string]any{}):
			args = append(args, reflect.ValueOf(map[string]any{"items": []any{map[string]any{"v": "rewrite"}}}))
		case pt == reflect.TypeOf(PutVerdict{}):
			// #912 re-review — a verdict-gated write: a STORING verdict, so the
			// write lands and its re-mint behaviour is what is judged.
			args = append(args, reflect.ValueOf(fixtureStoreVerdict))
		default:
			t.Errorf("#378 F2c: write method %s has a parameter of type %s this enumeration cannot synthesize — "+
				"extend it so the method is DRIVEN, never silently skipped", m.Name, pt)
			return nil, false
		}
	}
	return args, true
}

// TestIssue378_F2c_OnlyTheRefresherTerminalReMints — every exported Put*/Replace*
// method of the store, called on a RESIDENT cell whose BornAt age is INSIDE the
// lead window, must INHERIT BornAt — the keepwarm / seed / gvr-discovered /
// #258 / customer carriers all write through these. Only ReplaceIfGenRefresh
// (the refresher terminal) resets it.
func TestIssue378_F2c_OnlyTheRefresherTerminalReMints(t *testing.T) {
	// #1233: this test writes the store under a complete snapshot.
	CompleteRBACSnapshotForTest(t)
	const maxAge = 4 * time.Second // L = min(TTL=60s, maxAge/2) = 2s → window [2s, 4s)
	c := newResolvedCache(0, 0, 60*time.Second)
	c.maxEntryAge = maxAge
	clk := r378StoreClock(t, c)
	st := reflect.TypeOf(c)
	type cell struct {
		m    reflect.Method
		key  string
		in   ResolvedKeyInputs
		born time.Time
	}
	var cells []cell
	for i := 0; i < st.NumMethod(); i++ {
		m := st.Method(i)
		// The refresher terminal's re-mint and its verdict-gated wrapper (#912
		// re-review) are the one allowed re-mint.
		if !(strings.HasPrefix(m.Name, "Put") || strings.HasPrefix(m.Name, "Replace")) ||
			m.Name == "ReplaceIfGenRefresh" || m.Name == "ReplaceResolvedIfGenRefresh" {
			continue
		}
		in := ResolvedKeyInputs{CacheEntryClass: CacheEntryClassRAFullList, Namespace: "f2c", Name: m.Name}
		if m.Name == "PutContentIfGen" {
			// It writes only an apistage entry under its own key (TestIssue912_V3).
			in.CacheEntryClass = CacheEntryClassApistage
		}
		k := ComputeKey(in)
		inCopy := in
		c.put(k, &ResolvedEntry{RawJSON: []byte(`{"items":[{"v":"born"}]}`), Inputs: &inCopy})
		e, _ := c.GetNoTouch(k)
		cells = append(cells, cell{m: m, key: k, in: in, born: e.BornAt})
	}
	names := map[string]bool{}
	for _, x := range cells {
		names[x.m.Name] = true
	}
	// #912 delta-3 item 3 — the ungated primitives are unexported; these exported
	// writes wrap every one of them and are the only way another package reaches one.
	for _, must := range []string{"PutResolved", "PutResolvedIfGen", "ReplaceResolvedIfGen", "PutResolvedThenRemark",
		"PutResolvedEndingKnownStale", "PutRAFullList", "PutRAFullListIfGen", "PutContentIfGen"} {
		if !names[must] {
			t.Fatalf("#378 F2c: the enumeration did not find %s — the filter is broken (found %v)", must, names)
		}
	}
	clk.set(clk.now().Add(maxAge/2 + 300*time.Millisecond)) // every cell is now inside [maxAge-L, maxAge)

	for _, x := range cells {
		before, ok := c.GetNoTouch(x.key)
		if !ok {
			t.Fatalf("SETUP: %s cell not resident", x.m.Name)
		}
		args, ok := r378SynthArgs(t, c, x.m, x.key, x.in)
		if !ok {
			continue
		}
		x.m.Func.Call(args)
		after, ok := c.GetNoTouch(x.key)
		if !ok || after == before {
			t.Errorf("#378 F2c: %s did not write the resident in-window cell — the inherit claim would be vacuous", x.m.Name)
			continue
		}
		if !after.BornAt.Equal(x.born) {
			t.Errorf("#378 F2c RED: %s RESET BornAt of a resident in-window cell (%v → %v); only the refresher terminal "+
				"(ReplaceIfGenRefresh) may re-mint — any other setter lets a keepwarm/seed/customer write extend the C5 cap",
				x.m.Name, x.born, after.BornAt)
		}
	}
	t.Logf("#378 F2c enumerated write methods: %v", func() []string {
		var out []string
		for _, x := range cells {
			out = append(out, x.m.Name)
		}
		return out
	}())

	// The refresher terminal on the same in-window state RESETS BornAt (F2b at the store).
	put := r378RefreshPut(t, c)
	in := ResolvedKeyInputs{CacheEntryClass: "widgets", Namespace: "f2c", Name: "refresh"}
	k := ComputeKey(in)
	c.put(k, &ResolvedEntry{RawJSON: []byte(`1`), Inputs: &in})
	e0, _ := c.GetNoTouch(k)
	clk.set(clk.now().Add(maxAge/2 + 300*time.Millisecond))
	if !put(context.Background(), k, &ResolvedEntry{RawJSON: []byte(`2`), Inputs: &in}, c.CaptureGen(k)) {
		t.Fatal("ReplaceIfGenRefresh refused a live in-window cell")
	}
	e1, _ := c.GetNoTouch(k)
	if !e1.BornAt.After(e0.BornAt) {
		t.Fatalf("#378 F2c: ReplaceIfGenRefresh in the window must reset BornAt (%v → %v)", e0.BornAt, e1.BornAt)
	}
}

// r378Clock is a virtual store clock (ResolvedCacheStore.clock): it reads the
// instant the arm last set, and nothing else moves it.
type r378Clock struct {
	mu sync.Mutex
	at time.Time
}

func (k *r378Clock) now() time.Time { k.mu.Lock(); defer k.mu.Unlock(); return k.at }
func (k *r378Clock) set(at time.Time) {
	k.mu.Lock()
	k.at = at
	k.mu.Unlock()
}

// r378F4aTicks are the arm's reaper ticks, as offsets from the cells' birth: one
// per second like the 1 s summary ticker the arm used to sleep through, at the
// half second so no tick sits on a whole-second edge of the truncated
// TTLRemainingSeconds / LifetimeSeconds. Ticks 6.5 … 11.5 s are the six inside
// the lead window [6 s, 12 s); the last stops before the earliest possible
// SECOND window entry of a re-minted cell (6.5 s + 6 s).
func r378F4aTicks() []time.Duration {
	var out []time.Duration
	for s := 1; s <= 11; s++ {
		out = append(out, time.Duration(s)*time.Second+500*time.Millisecond)
	}
	return out
}

// r378RunF4aArm runs one F4a harness: 2,000 boot-born cells × 3 classes through
// the REAL refresher pool and the REAL reaper pass (#316 proactive enqueue,
// reapPastMaxEntryAge — the body of the summary tick), across the lead window.
// write is the refresher terminal under test.
//
// #930 — DETERMINISTIC. The store reads a virtual clock the arm sets to each
// tick's instant; the arm runs the reaper pass itself at that instant, then
// waits for the refresher to have NO key queued or in a worker's hands
// (WaitRefresherQuiescentForTest) before the next tick. So every tick sees every
// refresh the previous one caused, and no count depends on how fast this host
// runs: a reaper tick can no longer drift across the window edge, and the
// control can no longer fall short of the cells because the real window closed
// first (the two failure types of #930).
//
// Returns real resolves (Δcompleted − Δskipped_no_entry), BornAt resets per key,
// the cell count, and the handler calls made by each tick's pass.
func r378RunF4aArm(t *testing.T, writeFor func(c *ResolvedCacheStore) func(context.Context, string, *ResolvedEntry, uint64) bool) (real int64, resets map[string]int, cells int, perTick []int64) {
	t.Helper()
	cleanup := withCleanRefresher(t, 4, 0)
	defer cleanup()
	t.Setenv(envResolvedCacheTTLSeconds, "8")          // refresh enqueued past 3/4·TTL = 6s
	t.Setenv(envResolvedCacheMaxEntryAgeSeconds, "12") // L = min(8, 6) = 6 → window [6s, 12s)
	c := ResolvedCache()
	clk := &r378Clock{at: time.Now()}
	c.SetClockForTest(clk.now) // the store is reset with the refresher on cleanup
	write := writeFor(c)

	const perClass = 2000
	classes := []string{"restactions", "widgets", CacheEntryClassWidgetContent}
	born := clk.now()
	var keys []string
	for _, class := range classes {
		for i := 0; i < perClass; i++ {
			in := ResolvedKeyInputs{CacheEntryClass: class, Namespace: "f4a", Name: class + "-" + itoa378(i)}
			k := ComputeKey(in)
			c.put(k, &ResolvedEntry{RawJSON: []byte(`{"boot":1}`), Inputs: &in, SeededAtBoot: true, CreatedAt: born, BornAt: born})
			keys = append(keys, k)
		}
	}
	var mu sync.Mutex
	births := map[string]map[int64]bool{}
	for _, k := range keys {
		births[k] = map[int64]bool{born.UnixNano(): true}
	}
	var calls atomic.Int64
	for _, class := range classes {
		RegisterRefreshFunc(class, func(ctx context.Context, k string, used ResolvedKeyInputs) error {
			calls.Add(1)
			gen0 := c.CaptureGen(k)
			rctx := WithL1KeyContext(ctx, k)
			// The production refresher builds a FRESH entry (no SeededAtBoot, no BornAt).
			e := &ResolvedEntry{RawJSON: []byte(`{"refreshed":1}`), Inputs: &used}
			if write(rctx, k, e, gen0) {
				mu.Lock()
				births[k][e.BornAt.UnixNano()] = true
				mu.Unlock()
			}
			return nil
		})
	}
	r0 := RefresherStatsByStat()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartRefresher(ctx)
	base := RefresherWorkSnapshot()
	for _, at := range r378F4aTicks() {
		before := calls.Load()
		clk.set(born.Add(at))
		c.reapPastMaxEntryAge()
		if w, err := WaitRefresherQuiescentForTest(base, time.Minute); err != nil {
			t.Fatalf("SETUP: after the reaper tick at +%v: %v (outstanding=%d floored Δ=%d retried Δ=%d)",
				at, err, w.Outstanding, w.Floored-base.Floored, w.Retried-base.Retried)
		}
		perTick = append(perTick, calls.Load()-before)
	}
	r1 := RefresherStatsByStat()
	real = (r1["completed"] - r0["completed"]) - (r1["skipped_no_entry"] - r0["skipped_no_entry"])
	resets = map[string]int{}
	mu.Lock()
	for _, k := range keys {
		resets[k] = len(births[k]) - 1
	}
	mu.Unlock()
	t.Logf("F4a arm: cells=%d handler calls=%d per tick %v real resolves=%d (completed Δ=%d skipped_no_entry Δ=%d)",
		len(keys), calls.Load(), perTick, real, r1["completed"]-r0["completed"], r1["skipped_no_entry"]-r0["skipped_no_entry"])
	return real, resets, len(keys), perTick
}

func itoa378(i int) string {
	if i == 0 {
		return "0"
	}
	var b []byte
	for i > 0 {
		b = append([]byte{byte('0' + i%10)}, b...)
		i /= 10
	}
	return string(b)
}

// TestIssue378_F4a_NoAmplification_MultiTick — C3.
//
// WHAT THIS ARM DOES AND DOES NOT COVER, since #506 item 2 (2026-10-08).
//
// It compares the re-mint write against a window-predicate-forced-false twin
// through the SAME harness and the SAME reaper. So it measures the RE-MINT
// WRITE's cost: ReplaceIfGenRefresh rides a refresh that was happening anyway
// and adds no resolve of its own. That claim is unaffected by #506 item 2 and
// still binds.
//
// It CANNOT see the deadline-keyed trigger. reapPastMaxEntryAge now also enqueues
// on the BIRTH clock, and that trigger runs in BOTH arms, so its contribution
// cancels in the comparison. A reader must not take this arm's green as evidence
// that nothing adds resolves — the trigger deliberately does, which is the #506
// trade (a rebuild beats a cold navigation). The arm's own geometry reinforces
// this: TTL=8s/maxAge=12s puts the body threshold (3/4*TTL = 6s) and the birth
// threshold (maxAge - min(8,6) = 6s) at the SAME instant, so the trigger selects
// nothing the TTL condition had not already selected.
//
// The trigger's own bound — at most one resolve per cell per 24h WINDOW, not per
// 300s pass — rests on two mechanisms measured here all the same: a successful
// re-mint moves BornAt out of the window, and the refresher re-Put drops
// SeededAtBoot while a seeded insert never stamped lastRead, so the cell goes
// COLD and the warm gate excludes it from every later pass.
//
// #930 — COUNTS, NOT A REAL-TIME WINDOW. The arm used to sleep through the
// window and require every cell to refresh before it closed in real time; on a
// loaded host the control fell short (5,507 < 6,000) or a tick drifted across
// the window edge and the arms differed by one or two. Both arms now run the
// same 11 reaper ticks at exact virtual instants, each settled before the next
// (r378RunF4aArm), so the counts are exact: every cell is refreshed exactly once,
// at the window-entry tick (+6.5 s), in BOTH arms, tick for tick.
func TestIssue378_F4a_NoAmplification_MultiTick(t *testing.T) {
	// #1233: this test writes the store under a complete snapshot.
	CompleteRBACSnapshotForTest(t)
	// Control: the window predicate forced false — the same terminal write minus
	// the re-mint is exactly ReplaceIfGen (test-only seam: chosen here, never in
	// production code).
	ctlReal, ctlResets, n, ctlTicks := r378RunF4aArm(t, func(c *ResolvedCacheStore) func(context.Context, string, *ResolvedEntry, uint64) bool {
		return c.replaceIfGen
	})
	for k, r := range ctlResets {
		if r != 0 {
			t.Fatalf("CONTROL: the window-false twin reset BornAt of %s %d times", k, r)
		}
	}
	if ctlReal != int64(n) {
		t.Fatalf("SETUP: the control ran %d real resolves over %d cells, want exactly one each — the ticks must "+
			"carry every cell through the window entry once (per tick %v)", ctlReal, n, ctlTicks)
	}
	gotReal, resets, _, gotTicks := r378RunF4aArm(t, func(c *ResolvedCacheStore) func(context.Context, string, *ResolvedEntry, uint64) bool {
		return r378RefreshPut(t, c)
	})
	if gotReal != ctlReal || !reflect.DeepEqual(gotTicks, ctlTicks) {
		t.Fatalf("#378 F4a RED: the re-mint arm ran %d real resolves (per tick %v) vs %d (per tick %v) with the window "+
			"predicate forced false — the re-mint WRITE must ride refreshes that happen anyway, never add one "+
			"(0.30.185 amplification). Note this compares the write, not the #506 deadline TRIGGER, which runs in "+
			"both arms and deliberately does add refreshes", gotReal, gotTicks, ctlReal, ctlTicks)
	}
	bad := 0
	for _, r := range resets {
		if r != 1 {
			bad++
		}
	}
	if bad != 0 {
		t.Fatalf("#378 F4a RED: %d/%d cells did not get EXACTLY one BornAt reset across the window", bad, len(resets))
	}
}

// TestIssue378_F4b_DepMovesMidResolve_ReMintIsRemarked — #375 carried.
func TestIssue378_F4b_DepMovesMidResolve_ReMintIsRemarked(t *testing.T) {
	// #1233: this test writes the store under a complete snapshot.
	CompleteRBACSnapshotForTest(t)
	cleanup := withCleanRefresher(t, 1, 0)
	defer cleanup()
	t.Setenv(envResolvedCacheTTLSeconds, "60")
	t.Setenv(envResolvedCacheMaxEntryAgeSeconds, "4") // L = min(60, 2) = 2 → window [2s, 4s)
	c := ResolvedCache()
	put := r378RefreshPut(t, c)
	in := ResolvedKeyInputs{CacheEntryClass: "widgets", Name: "f4b"}
	key := ComputeKey(in)
	c.put(key, &ResolvedEntry{RawJSON: []byte(`{}`), Inputs: &in})
	e0, _ := c.GetNoTouch(key)
	time.Sleep(2300 * time.Millisecond) // into the window by real elapse

	var mu sync.Mutex
	var born []time.Time
	var accepted []bool
	var calls atomic.Int32
	RegisterRefreshFunc("widgets", func(ctx context.Context, k string, used ResolvedKeyInputs) error {
		n := calls.Add(1)
		gen0 := c.CaptureGen(k)
		rctx := WithL1KeyContext(ctx, k)
		Deps().Record(rctx, k, g375A, "ns", "f4b-dep")
		markUntrackedForTest(k) // #1724: the re-mint window applies to UNTRACKED cells only
		if n == 1 {
			Deps().OnUpdate(g375A, "ns", "f4b-dep") // the dep moves INSIDE the in-window re-resolve
		}
		e := &ResolvedEntry{RawJSON: []byte(`{}`), Inputs: &used}
		ok := put(rctx, k, e, gen0)
		mu.Lock()
		born, accepted = append(born, e.BornAt), append(accepted, ok)
		mu.Unlock()
		return nil
	})
	remark0 := Deps().Stats().MovedRemarkTotal
	remint0 := r378Stat(t, c, "remint_total")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartRefresher(ctx)
	enqueueRefreshForTest(key)
	waitFor(t, 5*time.Second, "the remarked follow-up refresh", func() bool { return calls.Load() >= 2 })
	time.Sleep(300 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if !accepted[0] || !accepted[1] {
		t.Fatalf("#378 F4b: refreshes accepted=%v, want both", accepted)
	}
	if !born[0].After(e0.BornAt) {
		t.Fatalf("#378 F4b RED: the in-window refresh whose dep moved mid-resolve was not re-minted (BornAt %v → %v)", e0.BornAt, born[0])
	}
	if d := Deps().Stats().MovedRemarkTotal - remark0; d < 1 {
		t.Fatalf("#378 F4b RED: the re-mint was not remarked (moved_remark_total Δ=%d) — #375's PUT-THEN-REMARK must ride the re-mint carrier", d)
	}
	if !born[1].Equal(born[0]) {
		t.Fatalf("#378 F4b RED: the follow-up refresh (new BornAt age ≈0, outside the window) must INHERIT the re-minted "+
			"BornAt %v, got %v", born[0], born[1])
	}
	if d := r378Stat(t, c, "remint_total") - remint0; d != 1 {
		t.Fatalf("#378 F4b: remint_total Δ=%d, want exactly 1", d)
	}
	if e, ok := c.GetNoTouch(key); !ok || !e.BornAt.Equal(born[0]) {
		t.Fatalf("#378 F4b: the resident cell must carry the re-minted BornAt")
	}
}
