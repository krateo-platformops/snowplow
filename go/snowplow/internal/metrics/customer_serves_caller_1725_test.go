package metrics

// customer_serves_caller_1725_test.go — #1725: caller_class on the customer
// serve instruments and the declined-serve counter on OTLP, through the REAL
// registration and callback, moved by the dispatchers' production recorder.
// Every series is pre-populated; the labels are the closed sets; the existing
// expvar maps keep their shape and the new keys carry the dimension.

import (
	"encoding/json"
	"expvar"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
)

func TestCustomerServes1725_CallerClassAndDeclinedOnOTLP(t *testing.T) {
	collectKeyed := func() (served, cold, declined map[string]int64, attrs map[string]map[string]bool) {
		served, cold, declined = map[string]int64{}, map[string]int64{}, map[string]int64{}
		attrs = map[string]map[string]bool{}
		note := func(k, v string) {
			if attrs[k] == nil {
				attrs[k] = map[string]bool{}
			}
			attrs[k][v] = true
		}
		pts := collect1265(t)
		for _, p := range pointsFor(pts, "snowplow_customer_serves_total") {
			served[p.attrs["handler"]+"|"+p.attrs["outcome"]+"|"+p.attrs["caller_class"]] = p.value
			note("caller_class", p.attrs["caller_class"])
		}
		for _, p := range pointsFor(pts, "snowplow_customer_serves_cold_total") {
			cold[p.attrs["handler"]+"|"+p.attrs["cause"]+"|"+p.attrs["caller_class"]] = p.value
			note("caller_class", p.attrs["caller_class"])
		}
		for _, p := range pointsFor(pts, "snowplow_customer_serves_declined_total") {
			declined[p.attrs["handler"]+"|"+p.attrs["caller_class"]+"|"+p.attrs["decline_reason"]] = p.value
			note("caller_class", p.attrs["caller_class"])
			note("decline_reason", p.attrs["decline_reason"])
			if len(p.attrs) != 3 {
				t.Fatalf("snowplow_customer_serves_declined_total emits %v, want exactly handler, caller_class, decline_reason", p.attrs)
			}
		}
		return
	}
	s0, c0, d0, attrs := collectKeyed()
	if len(s0) != 2*4*3 || len(c0) != 2*10*3 || len(d0) != 2*3*len(cache.DeclineReasons) {
		t.Fatalf("pre-populated series: served %d (want 24), cold %d (want 60: 2 handlers x 10 causes incl. evicted_memory #1724 x 3 classes), declined %d (want %d)", len(s0), len(c0), len(d0), 2*3*len(cache.DeclineReasons))
	}
	for _, c := range dispatchers.CallerClasses {
		if !attrs["caller_class"][c] {
			t.Fatalf("caller_class %q is not emitted", c)
		}
	}
	if len(attrs["caller_class"]) != len(dispatchers.CallerClasses) {
		t.Fatalf("caller_class values %v, want exactly %v", attrs["caller_class"], dispatchers.CallerClasses)
	}
	for _, r := range cache.DeclineReasons {
		if !attrs["decline_reason"][r.String()] {
			t.Fatalf("decline_reason %q is not emitted", r)
		}
	}
	if len(attrs["decline_reason"]) != len(cache.DeclineReasons) {
		t.Fatalf("decline_reason values %v, want exactly the closed set", attrs["decline_reason"])
	}

	dispatchers.RecordCustomerServeCallerForTest("restactions", "cold", "never_stored", "machine", "declared_write")
	dispatchers.RecordCustomerServeCallerForTest("restactions", "cold", "declined", "machine", "declared_write")
	dispatchers.RecordCustomerServeCallerForTest("widgets", "cold", "declined", "browser", "undeclared_extras")
	dispatchers.RecordCustomerServeCallerForTest("widgets", "fresh", "", "browser", "")
	dispatchers.RecordCustomerServeCallerForTest("widgets", "cold", "never_stored", "unknown", "")
	dispatchers.RecordCustomerServeCallerForTest("widgets", "cold", "never_stored", "wizard", "") // not a class: records nothing

	s1, c1, d1, _ := collectKeyed()
	moved := func(before, after map[string]int64) map[string]int64 {
		out := map[string]int64{}
		for k, v := range after {
			if v != before[k] {
				out[k] = v - before[k]
			}
		}
		return out
	}
	check := func(what string, got, want map[string]int64) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s moved %v, want %v", what, got, want)
		}
		for k, v := range want {
			if got[k] != v {
				t.Fatalf("%s moved %v, want %v", what, got, want)
			}
		}
	}
	check("serves", moved(s0, s1), map[string]int64{
		"restactions|cold|machine": 2, "widgets|cold|browser": 1, "widgets|fresh|browser": 1, "widgets|cold|unknown": 1})
	check("cold", moved(c0, c1), map[string]int64{
		"restactions|never_stored|machine": 1, "restactions|declined|machine": 1,
		"widgets|declined|browser": 1, "widgets|never_stored|unknown": 1})
	check("declined", moved(d0, d1), map[string]int64{
		"restactions|machine|declared_write": 2, "widgets|browser|undeclared_extras": 1})

	// The existing expvar maps keep their shape (the bench parses them) and sum
	// every caller; the dimension is the new keys.
	var plain map[string]map[string]map[string]uint64
	if err := json.Unmarshal([]byte(expvar.Get("snowplow_customer_serves_total").String()), &plain); err != nil {
		t.Fatalf("expvar snowplow_customer_serves_total: %v", err)
	}
	var by map[string]map[string]map[string]uint64
	if err := json.Unmarshal([]byte(expvar.Get("snowplow_customer_serves_by_caller_total").String()), &by); err != nil {
		t.Fatalf("expvar snowplow_customer_serves_by_caller_total: %v", err)
	}
	for h, outs := range plain {
		for o, cw := range outs {
			var sum uint64
			for _, n := range by[h][o] {
				sum += n
			}
			if sum != cw["none"] {
				t.Fatalf("expvar %s.%s: by_caller sums to %d, the unchanged map says %d", h, o, sum, cw["none"])
			}
		}
	}
	for _, k := range []string{"snowplow_customer_serves_cold_by_caller_total", "snowplow_customer_serves_declined_total"} {
		if expvar.Get(k) == nil {
			t.Fatalf("expvar key %s is not published", k)
		}
	}
}
