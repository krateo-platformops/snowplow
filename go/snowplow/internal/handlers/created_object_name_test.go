package handlers

import (
	"net/http"
	"strings"
	"testing"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
)

// The body of a create reaches the API server as it was sent, whether or not its
// name is read. The record has the name the API server answered with, else the one
// the body asks for when it is read.
func TestCreatedObjectName_TheBodyIsSentUnchanged(t *testing.T) {
	const (
		plain     = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cm-y}\ndata: {k: \"a & b, *c*, d!\"}\n"
		shared    = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cm-y, labels: &x {a: b}}\ndata: *x\n"
		plainJSON = `{"metadata":{"name":"cm-y"}}`
		refusal   = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403}`
	)
	longYAML := plain + "#" + strings.Repeat("x", yamlbody.MaxBytes-len(plain)-1)
	longJSON := `{"metadata":{"name":"cm-y"},"data":{"k":"` + strings.Repeat("x,", yamlbody.MaxBytes) + `"}}`
	lines := strings.Repeat("\n", yamlbody.MaxEntries-strings.Count(plain, "\n"))
	for name, c := range map[string]struct {
		h            func() http.Handler
		route, body  string
		status       int
		answer, want string
	}{
		"created":            {Call, "/call?", plain, http.StatusCreated, cmResponse957, "cm-x"},
		"created, shared":    {Call, "/call?", shared, http.StatusCreated, cmResponse957, "cm-x"},
		"refused":            {Call, "/call?", plain, http.StatusForbidden, refusal, "cm-y"},
		"refused, shared":    {Call, "/call?", shared, http.StatusForbidden, refusal, ""},
		"dry run":            {CallDryRun, "/call/dry-run?", plain, http.StatusForbidden, refusal, "cm-y"},
		"dry run, shared":    {CallDryRun, "/call/dry-run?", shared, http.StatusForbidden, refusal, ""},
		"long":               {Call, "/call?", longYAML, http.StatusForbidden, refusal, "cm-y"},
		"a byte more":        {Call, "/call?", longYAML + "x", http.StatusForbidden, refusal, ""},
		"created, longer":    {Call, "/call?", longYAML + "x", http.StatusCreated, cmResponse957, "cm-x"},
		"many lines":         {Call, "/call?", plain + lines, http.StatusForbidden, refusal, "cm-y"},
		"a line more":        {Call, "/call?", plain + lines + "\n", http.StatusForbidden, refusal, ""},
		"JSON, longer":       {Call, "/call?", longJSON, http.StatusForbidden, refusal, "cm-y"},
		"JSON, more lines":   {Call, "/call?", plainJSON + lines + "\n\n\n\n\n", http.StatusForbidden, refusal, "cm-y"},
		"JSON, with a & b *": {Call, "/call?", `{"metadata":{"name":"cm-y","a":"&x *x"}}`, http.StatusForbidden, refusal, "cm-y"},
	} {
		t.Run(name, func(t *testing.T) {
			recs, sent, w := serveAudit4(t, c.h(), http.MethodPost, c.route+cmQuery443, c.body, c.status, c.answer)
			if len(sent) != 1 || sent[0].body != c.body {
				t.Fatalf("RED: the API server received %d requests (answer %d), want one with the body as it was sent", len(sent), w.Code)
			}
			if len(recs) != 1 {
				t.Fatalf("RED: %d records, want 1", len(recs))
			}
			got := asStrings1291(recs[0])
			if got[krateoaudit.KeyObjectName] != c.want || got[krateoaudit.KeyObjectResource] != "configmaps" {
				t.Errorf("RED: the record names %q %q, want %q", got[krateoaudit.KeyObjectResource], got[krateoaudit.KeyObjectName], c.want)
			}
		})
	}
}

// Ordinary large objects are read for their name.
func TestCreatedObjectName_LargeOrdinaryObjects(t *testing.T) {
	const rules = 1_900
	role := "apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata:\n  name: large\nrules:\n"
	config := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: large\n  labels: {app: a, tier: b}\ndata:\n  settings.conf: |\n"
	for name, body := range map[string]string{
		"a role in YAML":       role + strings.Repeat("- apiGroups: [\"\"]\n  resources: [\"pods\"]\n  verbs: [\"get\", \"list\", \"watch\"]\n", rules),
		"a role in short YAML": role + strings.Repeat("- {apiGroups: [\"\"], resources: [\"pods\"], verbs: [\"get\", \"list\", \"watch\"]}\n", rules),
		"a role, one a line":   role + strings.Repeat("- apiGroups:\n  - \"\"\n  resources:\n  - pods\n  verbs:\n  - get\n  - list\n  - watch\n", 1_240),
		"a settings file":      config + strings.Repeat("    key = value # R&D: a & b, *not* an alias!\n", 4_200),
	} {
		if !yamlbody.Readable([]byte(body)) {
			t.Errorf("RED: %s, %d bytes and %d lines: it is not read", name, len(body), strings.Count(body, "\n"))
		}
		if got := metadataName([]byte(body)); got != "large" {
			t.Errorf("RED: %s: the name is %q, want large", name, got)
		}
	}
	asJSON := `{"metadata":{"name":"large"},"rules":[` + strings.Repeat(`{"apiGroups":[""],"resources":["pods"],"verbs":["get","list","watch"]},`, rules-1) + `{}]}`
	if !yamlbody.Fits([]byte(asJSON)) || metadataName([]byte(asJSON)) != "large" {
		t.Errorf("RED: a role in JSON, %d bytes: fits %v, name %q", len(asJSON), yamlbody.Fits([]byte(asJSON)), metadataName([]byte(asJSON)))
	}
}
