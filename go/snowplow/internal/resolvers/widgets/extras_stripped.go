package widgets

// extras_stripped.go — #1793: how many resolves had request extras removed by
// StripRequestExtras, per widget kind.
//
// The label is the widget's group/version/Kind (Resolve holds the object, not
// its resource). It is a CR-defined, bounded set. A request's key NAMES are
// client-chosen and a VALUE can carry identity, so neither is a label or a log
// field.

import (
	"expvar"
	"sync"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

var (
	extrasStrippedMu     sync.Mutex
	extrasStrippedCounts = map[string]uint64{}
	extrasStrippedOnce   sync.Once
)

// noteRequestExtrasStripped counts one resolve that dropped n > 0 request extras.
func noteRequestExtrasStripped(obj map[string]any, n int) {
	if n <= 0 {
		return
	}
	label := GetAPIVersion(obj) + "/" + GetKind(obj)
	extrasStrippedMu.Lock()
	extrasStrippedCounts[label]++
	extrasStrippedMu.Unlock()
}

// RequestExtrasStrippedSnapshot is the counter by widget group/version/Kind.
func RequestExtrasStrippedSnapshot() map[string]uint64 {
	extrasStrippedMu.Lock()
	defer extrasStrippedMu.Unlock()
	out := make(map[string]uint64, len(extrasStrippedCounts))
	for k, v := range extrasStrippedCounts {
		out[k] = v
	}
	return out
}

// AddRequestExtrasStrippedForTest moves the counter so the OTLP wiring can be
// asserted from the metrics package. Production MUST NOT use it.
func AddRequestExtrasStrippedForTest(kind string, n uint64) {
	extrasStrippedMu.Lock()
	extrasStrippedCounts[kind] += n
	extrasStrippedMu.Unlock()
}

// ResetRequestExtrasStrippedForTest zeroes the counter.
func ResetRequestExtrasStrippedForTest() {
	extrasStrippedMu.Lock()
	extrasStrippedCounts = map[string]uint64{}
	extrasStrippedMu.Unlock()
}

func init() {
	// CFG-1: published only when the cache is on, like every cache-path expvar.
	if cache.Disabled() {
		return
	}
	extrasStrippedOnce.Do(func() {
		expvar.Publish("snowplow_widget_request_extras_stripped_total", expvar.Func(func() any {
			return RequestExtrasStrippedSnapshot()
		}))
	})
}
