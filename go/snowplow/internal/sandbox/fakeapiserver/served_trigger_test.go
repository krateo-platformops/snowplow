//go:build js && wasm

package fakeapiserver

// The `served` trigger (#1735): a scripted status write whose timer starts when snowplow first
// serves the object to a top-level customer call, not when the object is written. The fake learns
// of a serve from ObserveServed (the js main registers it as dispatchers' served-objects observer);
// the arm is once per object uid per rule, bound to the uid read at serve time, and its log line
// is the one capture proofs time from.

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// zrServedRule is the "filed" rule with its timer started by the serve of the request.
func zrServedRule(incidentUID string) map[string]any {
	r := zrRule(incidentUID)
	r["id"] = "file-served-request"
	r["on"].(map[string]any)["verb"] = "served"
	return r
}

func servedHarness(t *testing.T) (*harness, string) {
	t.Helper()
	return zrHarnessRule(t, zrServedRule)
}

func zrObj(name string) ServedObject {
	return ServedObject{Group: zrGroup, Resource: "zendeskrequests", Namespace: "krateo-system", Name: name}
}

func servedEvents(h *harness) []map[string]any {
	var out []map[string]any
	for _, l := range h.log() {
		if l["event"] == "applyStatus.served" {
			out = append(out, l)
		}
	}
	return out
}

func raise(t *testing.T, h *harness, name, incidentUID string) {
	t.Helper()
	eq(t, h.do("POST", zrPath, req{as: "visitor", ct: "application/json", body: raiseBody(name, incidentUID)}).code, 201, "the visitor's create of "+name)
}

func cardOf(h *harness, name string) string {
	return cardState(h.do("GET", zrPath+"/"+name, req{as: "sa"}).body)
}

// deleteStored removes an object as a controller would (no verb of any identity here deletes it).
func deleteStored(h *harness, name string) {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	delete(h.s.store[zrGroup+"/zendeskrequests"], "krateo-system/"+name)
}

// The timer starts at the serve: the create arms nothing, the serve arms exactly once with its log
// line, the status is written afterMs later and not before, and a page served again re-arms
// nothing (no second line, no second write).
func TestServed_TimerStartsAtTheServeOnceAndNotAtTheWrite(t *testing.T) {
	h, uid := servedHarness(t)
	name := "zr-served-1"
	raise(t, h, name, uid)
	h.advance(10 * zrFileWait)
	eq(t, cardOf(h, name), "filing", "a create arms no served rule, however long it waits")
	eq(t, len(controllerLines(h.log())), 0, "controller lines before any serve")

	h.s.ObserveServed([]ServedObject{zrObj(name)})
	ev := servedEvents(h)
	eq(t, len(ev), 1, "served lines after the first serve")
	objUID := get(h.do("GET", zrPath+"/"+name, req{as: "sa"}).body, "metadata", "uid")
	eq(t, ev[0], map[string]any{"event": "applyStatus.served", "id": "file-served-request", "group": zrGroup, "resource": "zendeskrequests", "namespace": "krateo-system", "name": name, "uid": objUID, "afterMs": zrFileWait.Milliseconds(), "at": h.clockNow().UTC().Format(time.RFC3339Nano)}, "the served line: exactly the nine keys, no identity")
	h.advance(zrFileWait - time.Millisecond)
	eq(t, cardOf(h, name), "filing", "the status is not written before afterMs from the serve")
	h.advance(time.Millisecond)
	eq(t, cardOf(h, name), "filed", "the status is written afterMs after the serve")

	// served again, and again: nothing re-arms
	h.s.ObserveServed([]ServedObject{zrObj(name), zrObj(name)})
	h.s.ObserveServed([]ServedObject{zrObj(name)})
	h.advance(10 * zrFileWait)
	eq(t, len(servedEvents(h)), 1, "served lines after the page was served again")
	eq(t, len(controllerLines(h.log())), 1, "controller writes after the page was served again")
	eq(t, len(failures(h.log())), 0, "no failure line")
}

// A serve that is not of a matching object arms nothing: an object the rule's match refuses, an
// object of another kind, an object that is not stored, and a serve with nothing in it.
func TestServed_OnlyAMatchingStoredObjectArms(t *testing.T) {
	h, _ := servedHarness(t)
	other := "zr-other-incident"
	raise(t, h, other, "another-incidents-uid")
	h.s.ObserveServed([]ServedObject{
		zrObj(other), // stored, but the rule's match (the incident-uid label) refuses it
		{Group: "observability.krateo.io", Resource: "incidents", Namespace: "krateo-system", Name: incident}, // another kind
		zrObj("zr-never-stored"), // not stored
		{Group: zrGroup, Resource: "zendeskrequests", Namespace: "another-ns", Name: other}, // another namespace
	})
	h.s.ObserveServed(nil)
	h.advance(10 * zrFileWait)
	eq(t, len(servedEvents(h)), 0, "served lines")
	eq(t, len(controllerLines(h.log())), 0, "controller lines")
	eq(t, cardOf(h, other), "filing", "the refused object")
}

// The arm is bound to the uid read at the serve. The object is deleted before the timer runs: no
// write. Its name is taken by a new object (another uid) before it runs: that one is not written
// either, and serving it arms its own timer, because once-ness is by uid and not by name.
func TestServed_DeleteBeforeFireAndRecreateWriteNothing(t *testing.T) {
	h, uid := servedHarness(t)
	name := "zr-served-2"
	raise(t, h, name, uid)
	h.s.ObserveServed([]ServedObject{zrObj(name)})
	deleteStored(h, name)
	h.advance(zrFileWait)
	eq(t, len(controllerLines(h.log())), 0, "controller lines after the object was deleted before the timer")
	eq(t, len(failures(h.log())), 0, "a deleted object is not a failure: a controller does not write a gone object")

	raise(t, h, name, uid) // the same name, a new uid
	h.advance(10 * zrFileWait)
	eq(t, len(controllerLines(h.log())), 0, "the old arm wrote nothing to the object that took the name")
	eq(t, cardOf(h, name), "filing", "the new object")

	// and the arm is not by name: serving the new object arms it
	h.s.ObserveServed([]ServedObject{zrObj(name)})
	eq(t, len(servedEvents(h)), 2, "served lines: one per uid")
	h.advance(zrFileWait)
	eq(t, cardOf(h, name), "filed", "the new object, armed at its own serve")
	eq(t, len(controllerLines(h.log())), 1, "controller lines")

	// a timer already armed when the name is re-taken writes nothing to the new object
	name2 := "zr-served-3"
	raise(t, h, name2, uid)
	h.s.ObserveServed([]ServedObject{zrObj(name2)})
	deleteStored(h, name2)
	raise(t, h, name2, uid)
	h.advance(zrFileWait)
	eq(t, cardOf(h, name2), "filing", "an arm of the deleted object does not write the one that took its name")
	eq(t, len(controllerLines(h.log())), 1, "controller lines")
}

// An unknown on.verb is refused at load, naming the verb field and the verbs allowed; the five
// known ones load.
func TestServed_AnUnknownVerbIsRefusedAtLoad(t *testing.T) {
	for _, v := range []string{"served", "create", "patch", "update", "delete"} {
		if _, err := loadHarness(t, opts{edit: func(s map[string]any) { setRuleVerb(s, v) }}); err != nil {
			t.Errorf("verb %q is refused: %v", v, err)
		}
	}
	for _, v := range []string{"serve", "Served", "read", "get", "watch", ""} {
		_, err := loadHarness(t, opts{edit: func(s map[string]any) { setRuleVerb(s, v) }})
		if err == nil {
			t.Errorf("verb %q loads: a rule that is never fired must be refused", v)
			continue
		}
		if !strings.Contains(err.Error(), "on.verb") || !strings.Contains(err.Error(), "served") {
			t.Errorf("verb %q: the refusal does not name the verb field and the verbs allowed: %v", v, err)
		}
	}
}

func setRuleVerb(snap map[string]any, verb string) {
	rule := get(snap, "scripted").(map[string]any)["applyStatus"].([]any)[0].(map[string]any)
	rule["on"].(map[string]any)["verb"] = verb
}

// clockNow is the harness's fake clock, the one the fake's timers and its `at` run on.
func (h *harness) clockNow() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.now
}

// The line's `at` is the instant the afterMs timer starts from, on the injected clock: the status
// write lands afterMs after `at`, to the nanosecond, when the clock has moved between the create
// and the serve.
func TestServed_TheStatusWriteLandsAfterMsAfterTheLinesAt(t *testing.T) {
	h, uid := servedHarness(t)
	name := "zr-served-5"
	raise(t, h, name, uid)
	h.advance(7*time.Second + 123*time.Millisecond)
	h.s.ObserveServed([]ServedObject{zrObj(name)})
	ev := servedEvents(h)
	eq(t, len(ev), 1, "served lines")
	eq(t, len(ev[0]), 9, "keys of the line")
	for _, k := range []string{"event", "id", "group", "resource", "namespace", "name", "uid", "afterMs", "at"} {
		if _, ok := ev[0][k]; !ok {
			t.Errorf("the served line has no %q: %v", k, ev[0])
		}
	}
	at, err := time.Parse(time.RFC3339Nano, ev[0]["at"].(string))
	if err != nil {
		t.Fatalf("at is not RFC 3339 nano: %v", err)
	}
	eq(t, at, h.clockNow().UTC(), "at is the clock's instant at the serve")
	after := time.Duration(ev[0]["afterMs"].(int64)) * time.Millisecond
	h.advance(after - time.Nanosecond)
	eq(t, len(controllerLines(h.log())), 0, "no write before at+afterMs")
	h.advance(time.Nanosecond)
	eq(t, len(controllerLines(h.log())), 1, "the write at at+afterMs")
	eq(t, h.clockNow().UTC(), at.Add(after), "the write's instant")
	eq(t, get(h.do("GET", zrPath+"/"+name, req{as: "sa"}).body, "status", "created_at"), at.Add(after).Format(time.RFC3339), "the stamp is written at at+afterMs")
}

// With snowplow's served-objects observer unavailable (the cache is off) a snapshot with a `served`
// rule is refused at load, naming the rule and why: it could never arm. Rules of every other verb
// load as before.
func TestServed_ARuleThatCouldNeverArmIsRefusedAtLoad(t *testing.T) {
	why := errors.New("served rules need the cache on: test")
	_, err := loadHarness(t, opts{servedUnavailable: why, edit: func(s map[string]any) { setRuleVerb(s, "served") }})
	if err == nil {
		t.Fatal("a served rule loaded with the observer unavailable: it would run silently inert")
	}
	if !errors.Is(err, why) || !strings.Contains(err.Error(), "served rules need the cache on") {
		t.Errorf("the refusal does not say why: %v", err)
	}
	if _, err := loadHarness(t, opts{servedUnavailable: why}); err != nil {
		t.Errorf("a snapshot with no served rule is refused with the observer unavailable: %v", err)
	}
	h := newHarness(t, opts{})
	eq(t, h.s.HasServedRules(), false, "a snapshot with no served rule")
	h2, _ := servedHarness(t)
	eq(t, h2.s.HasServedRules(), true, "a snapshot with a served rule")
}

// No served rule in the snapshot: the observer has nothing to do and nothing is logged.
func TestServed_NoServedRuleIsInert(t *testing.T) {
	h, uid := zrHarness(t)
	name := "zr-served-4"
	raise(t, h, name, uid)
	before := len(h.log())
	h.s.ObserveServed([]ServedObject{zrObj(name)})
	eq(t, len(h.log()), before, "lines written by a serve with no served rule")
	h.advance(zrFileWait) // the create rule's own timer
	eq(t, cardOf(h, name), "filed", "the create rule is unaffected")
}
