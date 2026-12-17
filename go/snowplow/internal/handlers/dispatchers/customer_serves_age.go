package dispatchers

// customer_serves_age.go — #1265: the age at expiry of the cells that made an
// expired_ttl / evicted_maxage cold serve, by the class of the TTL that governed
// them. It answers, per run, whether the cold serves were cells expiring at the
// 3600 s store TTL or at a shorter per-entry bound (the catalog-unservable
// backstop, an external-TTL widget), which the cause alone cannot say.
//
// BOUNDED. A fixed bucket array per {cause, ttl_class}: both closed sets
// (coldCauseExpiredTTL, coldCauseEvictedMaxAge; cache.TTLClasses), so the series
// count is 2 x 2 x (len(bounds)+1) whatever the traffic. No key, no identity, no
// resource name: an age and two closed tokens. /debug/vars carries it as
// snowplow_customer_serves_cold_age_at_expiry_ms, and the OTLP mirror records a
// real histogram of the same samples through the recorder hook below (cache and
// dispatchers cannot import the metrics package).

import (
	"expvar"
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// ColdAgeAtExpiryBoundsMS are the explicit bucket bounds (ms): they bracket the
// 300 s UAF cap and the 3600 s store TTL, and the max entry age above it.
var ColdAgeAtExpiryBoundsMS = []float64{1000, 10000, 30000, 60000, 120000, 300000, 600000, 1800000, 3600000, 7200000, 21600000, 86400000}

// ageExpiryCauses are the two causes that carry an age, in emit order.
var ageExpiryCauses = []string{coldCauseExpiredTTL, coldCauseEvictedMaxAge}

var (
	// coldAgeBuckets[cause][class][bucket]; the last bucket is +Inf.
	coldAgeBuckets [2][3][]atomic.Uint64
	coldAgeSumMS   [2][3]atomic.Int64
	// coldAgeRecorder mirrors each sample onto the OTLP histogram. Nil until the
	// metrics package installs it.
	coldAgeRecorder atomic.Pointer[func(cause, class string, ageMS int64)]
)

func init() {
	for i := range coldAgeBuckets {
		for j := range coldAgeBuckets[i] {
			coldAgeBuckets[i][j] = make([]atomic.Uint64, len(ColdAgeAtExpiryBoundsMS)+1)
		}
	}
	expvar.Publish("snowplow_customer_serves_cold_age_at_expiry_ms", expvar.Func(func() any {
		out := map[string]map[string]map[string]any{}
		for _, c := range ColdAgeAtExpirySnapshot() {
			if out[c.Cause] == nil {
				out[c.Cause] = map[string]map[string]any{}
			}
			out[c.Cause][c.TTLClass] = map[string]any{"buckets": c.Buckets, "bounds_ms": ColdAgeAtExpiryBoundsMS, "sum_ms": c.SumMS}
		}
		return out
	}))
}

// SetColdAgeAtExpiryRecorder installs the OTLP histogram's recorder. Called once
// at metrics registration.
func SetColdAgeAtExpiryRecorder(f func(cause, class string, ageMS int64)) {
	if f == nil {
		coldAgeRecorder.Store(nil)
		return
	}
	coldAgeRecorder.Store(&f)
}

func ageCauseIndex(cause string) int {
	for i, c := range ageExpiryCauses {
		if c == cause {
			return i
		}
	}
	return -1
}

func ageClassIndex(class string) int {
	for i, c := range cache.TTLClasses {
		if c.String() == class {
			return i
		}
	}
	return -1
}

// observeColdAgeAtExpiry records one expiry sample. An unknown cause or class
// (not reachable from the closed sets) records nothing, so the series stay
// closed.
func observeColdAgeAtExpiry(cause, class string, ageMS int64) {
	ci, ki := ageCauseIndex(cause), ageClassIndex(class)
	if ci < 0 || ki < 0 {
		return
	}
	b := len(ColdAgeAtExpiryBoundsMS)
	for i, bound := range ColdAgeAtExpiryBoundsMS {
		if float64(ageMS) <= bound {
			b = i
			break
		}
	}
	coldAgeBuckets[ci][ki][b].Add(1)
	coldAgeSumMS[ci][ki].Add(ageMS)
	if f := coldAgeRecorder.Load(); f != nil {
		(*f)(cause, class, ageMS)
	}
}

// ColdAgeAtExpiryCell is one {cause, ttl_class} histogram, bucket counts
// non-cumulative, the last bucket +Inf.
type ColdAgeAtExpiryCell struct {
	Cause, TTLClass string
	Buckets         []uint64
	SumMS           int64
}

// ColdAgeAtExpirySnapshot is every {cause, ttl_class} cell, all pre-populated.
func ColdAgeAtExpirySnapshot() []ColdAgeAtExpiryCell {
	out := make([]ColdAgeAtExpiryCell, 0, len(ageExpiryCauses)*len(cache.TTLClasses))
	for ci, cause := range ageExpiryCauses {
		for ki, class := range cache.TTLClasses {
			bs := make([]uint64, len(coldAgeBuckets[ci][ki]))
			for i := range bs {
				bs[i] = coldAgeBuckets[ci][ki][i].Load()
			}
			out = append(out, ColdAgeAtExpiryCell{Cause: cause, TTLClass: class.String(), Buckets: bs, SumMS: coldAgeSumMS[ci][ki].Load()})
		}
	}
	return out
}
