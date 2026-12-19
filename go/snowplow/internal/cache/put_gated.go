// put_gated.go — the ONLY exported writes of a ResolvedEntry (#912 delta-3
// item 3). The COMPILER enforces the Put-gate rule: the ungated store methods
// (put, putIfGen, putThenRemark, putEndingKnownStale, replaceIfGen,
// replaceIfGenRefresh) are unexported, so no code outside this package can
// store a cell without going through one of these.
//
//   - The verdict-gated writes of a RESOLVE OUTPUT (a RESTAction or widget body,
//     the widget-content envelope, the raFullList full list — PutRAFullList and
//     PutRAFullListIfGen in ra_full_list_store.go). Each takes the Put-gate
//     verdict (PutGateVerdict) and stores nothing unless it allows the Put. A
//     site that mishandles a decline reason, or forgets to check, cannot store a
//     declined resolve: the write itself refuses.
//   - PutContentIfGen, the write of a GET-only CONTENT cell (apistage,
//     cluster_list, the incremental list cells): the raw apiserver envelope of
//     one GET or LIST, which no RESTAction stage, write or external endpoint can
//     reach. It takes no verdict, and it can write nothing but such a cell.
//
// Test fixtures write through the gated methods with a verdict of a resolve that
// recorded nothing.
//
// #1787 — each verdict-gated write also stamps, from the verdict, whether the
// cell is PROVISIONAL (PutVerdict.stamp, provisional.go): the mark has no other
// writer, so a provisional answer cannot be stored as an ordinary cell.

package cache

import "context"

// PutResolved is put (the plain insert-or-replace, no generation guard), gated
// by v. It reports whether it wrote.
func (c *ResolvedCacheStore) PutResolved(v PutVerdict, key string, entry *ResolvedEntry) bool {
	if !v.Store() {
		return false
	}
	v.stamp(entry)
	stored := c.put(key, entry)
	afterProvisionalPut(entry, stored)
	return stored
}

// PutResolvedIfGen is putIfGen, gated by v. It reports only whether it wrote,
// so it compares nothing (#1321 M1), and no production write of a cell a
// /refreshes stream can be armed on may use it: they use
// PutResolvedIfGenOutcome (the C1w write-site census).
func (c *ResolvedCacheStore) PutResolvedIfGen(ctx context.Context, v PutVerdict, key string, entry *ResolvedEntry, capturedGen uint64) bool {
	if !v.Store() {
		return false
	}
	v.stamp(entry)
	stored := c.putIfGen(ctx, key, entry, capturedGen)
	afterProvisionalPut(entry, stored)
	return stored
}

// PutResolvedIfGenOutcome is putIfGenOutcome, gated by v: PutResolvedIfGen
// reporting whether the accepted Put changed the stored bytes (#1321). Every
// production gen-guarded write of an armable cell uses it and hands the
// outcome to the publish gate: the cold-dispatch fills, the seed terminal Put
// and the walker's widgetContent shell Put (put_outcome.go, WRITE SITES).
func (c *ResolvedCacheStore) PutResolvedIfGenOutcome(ctx context.Context, v PutVerdict, key string, entry *ResolvedEntry, capturedGen uint64) PutOutcome {
	if !v.Store() {
		return PutRefused
	}
	v.stamp(entry)
	put := c.putIfGenOutcome(ctx, key, entry, capturedGen)
	afterProvisionalPut(entry, put.Stored())
	return put
}

// PutResolvedThenRemark is putThenRemark, gated by v. #1321 — it reports the
// write's outcome, which its callers (the pre-readyz boot seed and walker
// carriers) hand to the publish gate.
func (c *ResolvedCacheStore) PutResolvedThenRemark(ctx context.Context, v PutVerdict, key string, entry *ResolvedEntry) PutOutcome {
	if !v.Store() {
		return PutRefused
	}
	v.stamp(entry)
	put := c.putThenRemark(ctx, key, entry)
	afterProvisionalPut(entry, put.Stored())
	return put
}

// PutResolvedEndingKnownStale is putEndingKnownStale, gated by v. #1321 — it
// reports the write's outcome, which the external-TTL widget Put hands to the
// publish gate.
func (c *ResolvedCacheStore) PutResolvedEndingKnownStale(ctx context.Context, v PutVerdict, key string, entry *ResolvedEntry) PutOutcome {
	if !v.Store() {
		return PutRefused
	}
	v.stamp(entry)
	put := c.putEndingKnownStale(ctx, key, entry)
	afterProvisionalPut(entry, put.Stored())
	return put
}

// ReplaceResolvedIfGen is replaceIfGen (replace a live entry, never insert),
// gated by v.
func (c *ResolvedCacheStore) ReplaceResolvedIfGen(ctx context.Context, v PutVerdict, key string, entry *ResolvedEntry, capturedGen uint64) bool {
	if !v.Store() {
		return false
	}
	v.stamp(entry)
	stored := c.replaceIfGen(ctx, key, entry, capturedGen)
	afterProvisionalPut(entry, stored)
	return stored
}

// ReplaceResolvedIfGenRefresh is replaceIfGenRefresh, gated by v. #1321 — it
// reports the Put's outcome; PublishRefreshed publishes only a PutChanged.
func (c *ResolvedCacheStore) ReplaceResolvedIfGenRefresh(ctx context.Context, v PutVerdict, key string, entry *ResolvedEntry, capturedGen uint64) PutOutcome {
	if !v.Store() {
		return PutRefused
	}
	v.stamp(entry)
	put := c.replaceIfGenRefresh(ctx, key, entry, capturedGen)
	afterProvisionalPut(entry, put.Stored())
	return put
}

// PutContentIfGen is putIfGen for a GET-only CONTENT cell. It refuses (stores
// nothing, returns false) any entry that is not one: its Inputs must carry the
// apistage class, and key must be the key those Inputs compute. So a resolve
// output — whose Inputs carry its own class (restactions, widgets,
// widgetContent, raFullList) and whose key folds its identity — can never be
// written through it.
func (c *ResolvedCacheStore) PutContentIfGen(ctx context.Context, key string, entry *ResolvedEntry, capturedGen uint64) bool {
	if entry == nil || entry.Inputs == nil || !isContentCellKey(key, *entry.Inputs) {
		return false
	}
	// #443 (a) — an inert (dry-run) resolve persists nothing (the resolve path
	// reaches this method directly, so it says so itself). putIfGen runs the
	// store's admission as well (#1233).
	if Inert(ctx) {
		return false
	}
	return c.putIfGen(ctx, key, entry, capturedGen)
}

// isContentCellKey reports whether key is the content-cell key of in: the
// apistage class, and the key its inputs compute. It re-hashes the entry's
// CARRIED inputs, which were minted (identity-free, by contentKeyInputsQ) where
// the key was.
func isContentCellKey(key string, in ResolvedKeyInputs) bool {
	return in.CacheEntryClass == CacheEntryClassApistage && ComputeKey(in) == key
}
