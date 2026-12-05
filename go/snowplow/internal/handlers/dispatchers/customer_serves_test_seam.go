// customer_serves_test_seam.go — the cross-package test seam over the #1265
// customer-serve recorder, for the OTLP mirror's falsifier in internal/metrics
// (Go test files are not importable across packages; same reason as
// l1_lookup_test_seam.go).
//
// It is a fixture, not a stub of the thing under test: it counts through the
// SAME customerServe.end the dispatchers' deferred recorder runs, upstream of
// the accessors and the observable callback the falsifier asserts on. The
// dispatcher arms that decide outcomes live in
// issue1265_customer_serves_test.go.
//
// Production code MUST NOT call it.
package dispatchers

import "github.com/krateo-platformops/snowplow/internal/cache"

// RecordCustomerServeForTest counts one decided serve for handler
// (restactions | widgets), outcome (fresh | stale | cold | refused) and, on a
// cold serve, cause. An unknown handler or outcome records nothing.
func RecordCustomerServeForTest(handler, outcome, cause string) {
	s := &customerServe{counted: true, decided: true, cause: cause}
	found := false
	for h, n := range serveHandlerNames {
		if n == handler {
			s.handler, found = serveHandler(h), true
		}
	}
	if !found {
		return
	}
	found = false
	for o, n := range serveOutcomeNames {
		if n == outcome {
			s.outcome, found = serveOutcome(o), true
		}
	}
	if !found {
		return
	}
	s.end()
}

// RecordCustomerServeCallerForTest is RecordCustomerServeForTest with a caller
// class (browser | machine | unknown) and, on a cold serve, an own decline
// reason (a cache.DeclineReason name, "" for none). An unknown class or reason
// records nothing. Production code MUST NOT call it.
func RecordCustomerServeCallerForTest(handler, outcome, cause, caller, decline string) {
	s := &customerServe{counted: true, decided: true, cause: cause}
	found := false
	for h, n := range serveHandlerNames {
		if n == handler {
			s.handler, found = serveHandler(h), true
		}
	}
	if !found {
		return
	}
	found = false
	for o, n := range serveOutcomeNames {
		if n == outcome {
			s.outcome, found = serveOutcome(o), true
		}
	}
	if !found {
		return
	}
	found = false
	for c, n := range callerClassNames {
		if n == caller {
			s.caller, found = callerClass(c), true
		}
	}
	if !found {
		return
	}
	if decline != "" {
		found = false
		for _, r := range cache.DeclineReasons {
			if r.String() == decline {
				s.ownDecline, found = r, true
			}
		}
		if !found {
			return
		}
	}
	s.end()
}

// RecordColdAgeAtExpiryForTest records one expiry sample through the same
// observer customerServe.end uses (cross-package seam for the OTLP histogram's
// falsifier). Production code MUST NOT call it.
func RecordColdAgeAtExpiryForTest(cause, class string, ageMS int64) {
	observeColdAgeAtExpiry(cause, class, ageMS)
}
