package audit

import (
	"testing"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/audit/audittest"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// The type decides the scope, on every record that names an object, whatever
// became of the request and whatever its namespace says.
func TestObjectScope(t *testing.T) {
	asked := 0
	SetScopeReader(func(gvr schema.GroupVersionResource) (bool, bool) {
		asked++
		namespaced, known := map[string]bool{"/v1/configmaps": true, "/v1/namespaces": false, "/v1/nodes": false,
			"rbac.authorization.k8s.io/v1/clusterroles": false}[gvr.Group+"/"+gvr.Version+"/"+gvr.Resource]
		return namespaced, known
	})
	t.Cleanup(func() { SetScopeReader(nil) })
	for name, c := range map[string]struct {
		ev   Event
		want string
	}{
		"cluster-wide":                       {Event{Action: "call", Version: "v1", Resource: "nodes", ObjectName: "n"}, "cluster"},
		"cluster-wide, in a group":           {Event{Action: "call", Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles", ObjectName: "r"}, "cluster"},
		"a stage":                            {Event{Action: "restaction", Version: "v1", Resource: "nodes", ObjectName: "n"}, "cluster"},
		"a dry run":                          {Event{Action: "call", DryRun: true, Version: "v1", Resource: "nodes", ObjectName: "n"}, "cluster"},
		"namespaced":                         {Event{Action: "call", Version: "v1", Resource: "configmaps", Namespace: "team-a", ObjectName: "c"}, "namespaced"},
		"namespaced, no namespace asked for": {Event{Action: "call", Version: "v1", Resource: "configmaps", ObjectName: "c"}, "namespaced"},
		"a Namespace, in its own name":       {Event{Action: "call", Version: "v1", Resource: "namespaces", Namespace: "team-a", ObjectName: "team-a"}, "cluster"},
		"a type not known":                   {Event{Action: "call", Group: "example.org", Version: "v1", Resource: "things", ObjectName: "x"}, ""},
		"not known, in a namespace":          {Event{Action: "call", Group: "example.org", Version: "v1", Resource: "things", Namespace: "team-a", ObjectName: "x"}, "namespaced"},
		"cluster-wide, asked in a namespace": {Event{Action: "call", Version: "v1", Resource: "nodes", Namespace: "team-a", ObjectName: "n"}, ""},
		"a version not known":                {Event{Action: "call", Version: "v2", Resource: "nodes", ObjectName: "n"}, ""},
	} {
		for _, outcome := range []string{OutcomeSuccess, OutcomeFailure, OutcomeDenied} {
			c.ev.HTTPMethod, c.ev.Verb, c.ev.Outcome = "DELETE", "delete", outcome
			if got := scopeOnRecord(t, c.ev); got != c.want {
				t.Errorf("RED: %s, %s: %q, want %q", name, outcome, got, c.want)
			}
		}
	}

	asked = 0
	if got := scopeOnRecord(t, Event{Action: "restaction", HTTPMethod: "POST", Verb: "post", Outcome: OutcomeSuccess, ServerAddress: "api.example.org"}); got != "" || asked != 0 {
		t.Errorf("RED: no Kubernetes target: %q, asked %d times", got, asked)
	}
	SetScopeReader(nil)
	if got := scopeOnRecord(t, Event{Action: "call", HTTPMethod: "DELETE", Verb: "delete", Outcome: OutcomeSuccess, Version: "v1", Resource: "nodes", ObjectName: "n"}); got != "" {
		t.Errorf("RED: no reader: %q", got)
	}
}

func scopeOnRecord(t *testing.T, ev Event) string {
	t.Helper()
	for _, kv := range audittest.Attributes(record1291(t, userCtx(jwtutil.UserInfo{Username: "alice"}), ev).Only(t)) {
		if string(kv.Key) == krateoaudit.KeyObjectScope {
			return kv.Value.AsString()
		}
	}
	return ""
}
