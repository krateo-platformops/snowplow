//go:build js && wasm

package fakeapiserver

import (
	"encoding/json"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Snapshot is snapshot.json (SNAPSHOT.md §3), as far as the apiserver reads it. bridge.js has
// already validated it with snapshot-rules.js before the program runs.
type Snapshot struct {
	Schema       int `json:"schema"`
	CapturedFrom struct {
		Server string `json:"server"`
		// The reference cluster's rules-review answer (§4, §11.1), replayed on every
		// SelfSubjectRulesReview. Absent, the answer is complete.
		SelfSubjectRulesReview *struct {
			Incomplete      bool   `json:"incomplete"`
			EvaluationError string `json:"evaluationError,omitempty"`
		} `json:"selfSubjectRulesReview,omitempty"`
	} `json:"capturedFrom"`
	ResourceVersion string `json:"resourceVersion"`
	Discovery       struct {
		API       json.RawMessage                   `json:"api"`
		APIs      json.RawMessage                   `json:"apis"`
		Resources map[string]metav1.APIResourceList `json:"resources"`
	} `json:"discovery"`
	Identity struct {
		AuthnNamespace string `json:"authnNamespace"`
		ServiceAccount struct {
			Namespace string `json:"namespace"`
			Name      string `json:"name"`
		} `json:"serviceAccount"`
		Visitor struct {
			Username string   `json:"username"`
			Groups   []string `json:"groups"`
			Name     string   `json:"name"`
		} `json:"visitor"`
	} `json:"identity"`
	Scripted struct {
		ApplyStatus []Rule `json:"applyStatus"`
	} `json:"scripted"`
}

// The verbs a scripted.applyStatus rule's on.verb may name (§6). A write verb arms the rule's
// timer when that write commits (fireRules, from writes.go). verbServed arms it when snowplow first
// serves the object to a top-level customer call (ObserveServed, #1735): the one verb no request
// of the fake's own carries, so a story state that must stay visible for afterMs after the visitor
// first SEES an object can be written without depending on how fast the page rendered. New refuses
// any other verb at load: a rule whose verb is never fired is a defective rule, and leaving it
// silent would be a capture that hangs.
const (
	verbCreate = "create"
	verbPatch  = "patch"
	verbUpdate = "update"
	verbDelete = "delete"
	verbServed = "served"
)

// ruleVerbs is every on.verb a rule may carry.
var ruleVerbs = map[string]bool{verbCreate: true, verbPatch: true, verbUpdate: true, verbDelete: true, verbServed: true}

// Rule is one scripted.applyStatus rule (§6).
type Rule struct {
	ID string `json:"id"`
	On struct {
		Verb      string         `json:"verb"`
		Group     string         `json:"group"`
		Resource  string         `json:"resource"`
		Namespace string         `json:"namespace"`
		Name      *string        `json:"name,omitempty"`
		Match     map[string]any `json:"match,omitempty"`
	} `json:"on"`
	AfterMs int64           `json:"afterMs"`
	Target  json.RawMessage `json:"target"`
	Status  map[string]any  `json:"status"`
	Stamp   []string        `json:"stamp,omitempty"`
}

// target is a rule's resolved target; trigger means "the written object", which fireRules resolves
// to that object: its name and its UID, so the write is for the object the rule fired on and not for
// another one that has taken its name since.
type target struct {
	Trigger                          bool
	Group, Resource, Namespace, Name string
	UID                              string
}

// ruleTarget is a rule's target as an object (§6).
type ruleTarget struct {
	Group     string `json:"group"`
	Resource  string `json:"resource"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

func (r Rule) target() (target, error) {
	var s string
	if err := json.Unmarshal(r.Target, &s); err == nil {
		if s != "trigger" {
			return target{}, fmt.Errorf("rule %s: target %q", r.ID, s)
		}
		return target{Trigger: true}, nil
	}
	var t ruleTarget
	if err := json.Unmarshal(r.Target, &t); err != nil {
		return target{}, fmt.Errorf("rule %s: target: %v", r.ID, err)
	}
	return target{Group: t.Group, Resource: t.Resource, Namespace: t.Namespace, Name: t.Name}, nil
}

// page is one object page, objects/<n>.json.
type page struct {
	Items []map[string]any `json:"items"`
}
