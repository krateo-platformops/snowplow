// watch_signs_expvar.go: which types' watches are quiet now (watch_signs.go), as
// snowplow_watch_quiet on /debug/vars. On OTLP their number is the state watch_quiet of
// snowplow_informer_servable.

package cache

import (
	"expvar"
	"sync"
	"time"
)

// QuietWatches returns, for every type whose watch is quiet now, the seconds since anything
// came on it. An empty map means that all are heard.
func QuietWatches() map[string]float64 {
	out := map[string]float64{}
	b := liveWatchSigns.Load()
	if b == nil {
		return out
	}
	b.watchSignsAt()
	b.mu.Lock()
	defer b.mu.Unlock()
	now := watchSignsNow()
	for gvr := range b.view.Load().quiet.gvrs {
		out[gvr.String()] = time.Duration(now - b.live[gvr].last.Load()).Seconds()
	}
	return out
}

func init() {
	// CFG-1: with the cache off there are no watches, so the key is absent, like every
	// other cache-side publisher.
	if Disabled() {
		return
	}
	registerWatchQuietExpvar()
}

var watchQuietExpvarOnce sync.Once

func registerWatchQuietExpvar() {
	watchQuietExpvarOnce.Do(func() {
		expvar.Publish("snowplow_watch_quiet", expvar.Func(func() any {
			quiet := QuietWatches()
			return map[string]any{"types": len(quiet), "seconds_since_last_sign": quiet}
		}))
	})
}
