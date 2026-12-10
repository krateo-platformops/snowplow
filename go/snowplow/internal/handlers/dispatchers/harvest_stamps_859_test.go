package dispatchers

// harvest_stamps_859_test.go — #859 N2. The deleted #857 file asserted that a
// re-sighting of a harvested widget keeps its first-write stamps. The entry
// holds no copy of the CR any more (#859), so a re-sighting must change
// nothing at all: NavOrder (the frontend first-nav priority), RootIndex (the
// first-nav segment) and the pagination tuple stay as the first sighting
// stamped them, however the widget changed and wherever the walk meets it again.

import (
	"context"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// TestS859_ACoveragePassIsAnObservation — recordWalkCoverage reads the live
// apiRefs for its figure. It must not act on a verdict: no seed counter moves
// and no harvested coordinate is forgotten, whether the widget is gone or has
// no servable informer.
func TestS859_ACoveragePassIsAnObservation(t *testing.T) {
	r := newCovRig(t)
	mk := func(name string) *unstructured.Unstructured {
		w := s859Widget("1", s859RA_A, nil)
		w.SetName(name)
		return w
	}
	present, gone, unknown := mk("cov-present"), mk("cov-gone"), mk("cov-unknown")
	putLive(h1WidgetGVR, present)
	putLive(h1WidgetGVR, gone)
	deleteLive(h1WidgetGVR, h1NS, "cov-gone") // an authoritative absence
	// "cov-unknown": in no store, no informer: the read answers Unknown.
	for _, w := range []*unstructured.Unstructured{present, gone, unknown} {
		r.nav.harvestNavWidget(w, h1WidgetGVR, unpaginatedPrewarm, nil, walkOwner{})
	}
	t.Cleanup(func() { deleteLive(h1WidgetGVR, h1NS, "cov-present") })

	goneBefore, unknownBefore := seedWidgetLiveGoneTotal.Load(), seedWidgetLiveUnknownTotal.Load()
	forgottenBefore := harvestForgottenNavTotal.Load()

	recordWalkCoverage(1, walkPassCompleted)

	if seedWidgetLiveGoneTotal.Load() != goneBefore || seedWidgetLiveUnknownTotal.Load() != unknownBefore {
		t.Fatal("a coverage pass moved a seed live-verdict counter: an observation counted a seed event")
	}
	if harvestForgottenNavTotal.Load() != forgottenBefore || len(r.nav.snapshot()) != 3 {
		t.Fatalf("a coverage pass forgot a harvested coordinate (set size %d)", len(r.nav.snapshot()))
	}
	if got := lastHarvestedRestActions.Load(); got != 1 {
		t.Fatalf("the figure must count the one live apiRef (RA-A, from the present widget), got %d", got)
	}
}

// TestS859_KeepwarmSeedsTheLiveSpec_AndAgeSkipsTheWarmCell is the keep-warm
// mode of the non-walking seed: an edited widget is resolved with its NEW spec
// (no copy from the walk), and a second sweep finds the cell it just minted
// younger than the age-skip threshold and resolves nothing.
func TestS859_KeepwarmSeedsTheLiveSpec_AndAgeSkipsTheWarmCell(t *testing.T) {
	env, rec := s859Env(t)
	s859Edit("2", s859RA_B)
	deps := env.deps
	deps.rw = env.rw
	s859BindingTargets(t)
	deps.lister = func(context.Context) ([]navigationRoot, error) {
		t.Fatal("the keep-warm sweep walked: the test is not exercising the non-walking path")
		return nil, nil
	}
	ctx := cache.WithBootResumeAttempt(context.Background(), 1)

	if err := rePrewarmBootScoped(ctx, deps, seedModeKeepwarm); err != nil {
		t.Fatal(err)
	}
	s859RequireOnlyB(t, rec, "keep-warm sweep")

	// Second sweep: the cell minted above is live and younger than the
	// threshold, so the age-skip elides the resolve.
	skips := keepwarmAgeSkipTotal.Load()
	rec.reset()
	if err := rePrewarmBootScoped(ctx, deps, seedModeKeepwarm); err != nil {
		t.Fatal(err)
	}
	if n := len(rec.widgetResolves()); n != 0 {
		t.Fatalf("the second sweep re-resolved the warm widget %d time(s): the age-skip did not hold", n)
	}
	if keepwarmAgeSkipTotal.Load() == skips {
		t.Fatal("the second sweep skipped nothing by age: the first sweep minted no cell the skip could see")
	}
}

func TestS859_AReSightingKeepsTheHarvestStamps(t *testing.T) {
	h := newNavWidgetHarvester()

	// Root 0 reaches the widget first, then another widget; root 1 reaches the
	// first widget again after an edit.
	h.BeginRoot()
	first := s859Widget("1", s859RA_A, nil)
	other := s859Widget("1", s859RA_A, nil)
	other.SetName("other-widget")
	h.harvestNavWidget(first, h1WidgetGVR, unpaginatedPrewarm, nil, walkOwner{})
	h.harvestNavWidget(other, h1WidgetGVR, unpaginatedPrewarm, nil, walkOwner{})

	stampsOf := func() (navWidgetEntry, int) {
		var got navWidgetEntry
		n := 0
		for _, e := range h.snapshot() {
			if e.Name == s859Name {
				got = e
				n++
			}
		}
		return got, n
	}
	before, n := stampsOf()
	if n != 1 {
		t.Fatalf("setup: want one entry for the widget, got %d", n)
	}

	h.BeginRoot() // the walk moved on: curRoot and navSeq both differ now
	edited := s859Widget("2", s859RA_B, map[string]any{"variant": "edited"})
	h.harvestNavWidget(edited, h1WidgetGVR, unpaginatedPrewarm, nil, walkOwner{})

	after, n := stampsOf()
	if n != 1 {
		t.Fatalf("a re-sighting must not add an entry: got %d", n)
	}
	if after.NavOrder != before.NavOrder {
		t.Fatalf("re-sighting moved NavOrder %d -> %d (first write wins)", before.NavOrder, after.NavOrder)
	}
	if after.RootIndex != before.RootIndex {
		t.Fatalf("re-sighting moved RootIndex %d -> %d (first write wins)", before.RootIndex, after.RootIndex)
	}
	if after.Pagination != before.Pagination {
		t.Fatalf("re-sighting moved the pagination tuple %v -> %v", before.Pagination, after.Pagination)
	}
	if len(h.snapshot()) != 2 {
		t.Fatalf("a re-sighting changed the harvested set size: %d", len(h.snapshot()))
	}
}
