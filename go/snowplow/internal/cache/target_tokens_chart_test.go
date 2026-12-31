package cache

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

// The chart value targetTokens becomes TARGET_TOKENS, and without it there is no such key.
// Rendered by the real helm, like the chart tests of #1334.
func TestTargetTokensChart_RenderedOnlyWhenSet(t *testing.T) {
	render := func(values string) (string, bool, error) {
		file := filepath.Join(t.TempDir(), "values.yaml")
		if err := os.WriteFile(file, []byte(values), 0o600); err != nil {
			t.Fatal(err)
		}
		out, err := i1334RenderChart(t, "templates/configmap.yaml", "-f", file)
		if err != nil {
			return out, false, err
		}
		var cm corev1.ConfigMap
		if err := yaml.Unmarshal([]byte(out), &cm); err != nil {
			t.Fatalf("the ConfigMap does not parse: %v\n%s", err, out)
		}
		v, ok := cm.Data["TARGET_TOKENS"]
		return v, ok, nil
	}
	for _, values := range []string{"{}", "targetTokens: []"} {
		if v, ok, err := render(values); err != nil || ok {
			t.Errorf("RED: with %s: TARGET_TOKENS is %q (%v)", values, v, err)
		}
	}
	v, ok, err := render("targetTokens:\n- address: http://reports.reporting.svc.cluster.local:8080\n  audience: reports.reporting\n- address: https://wiki.example.com\n  audience: https://wiki.example.com/api\n")
	var got []struct{ Address, Audience string }
	if err != nil || !ok || json.Unmarshal([]byte(v), &got) != nil || len(got) != 2 ||
		got[0].Address != "http://reports.reporting.svc.cluster.local:8080" || got[0].Audience != "reports.reporting" ||
		got[1].Address != "https://wiki.example.com" || got[1].Audience != "https://wiki.example.com/api" {
		t.Errorf("RED: TARGET_TOKENS is %q (there: %v, %v)", v, ok, err)
	}
	for what, values := range map[string]string{
		"a path":           "targetTokens: [{address: 'http://reports.reporting/x', audience: reports.reporting}]",
		"no scheme":        "targetTokens: [{address: reports.reporting, audience: reports.reporting}]",
		"no audience":      "targetTokens: [{address: 'http://reports.reporting'}]",
		"an unknown field": "targetTokens: [{address: 'http://reports.reporting', audience: reports.reporting, name: x}]",
		"not a list":       "targetTokens: {address: 'http://reports.reporting'}",
	} {
		if out, _, err := render(values); err == nil {
			t.Errorf("RED: the schema takes %s", what)
		} else if !strings.Contains(out, "targetTokens") {
			t.Errorf("RED: %s: the refusal does not name the value: %s", what, out)
		}
	}
	if out, _, err := render("env: {TARGET_TOKENS: '[]'}"); err == nil || !strings.Contains(out, "set targetTokens") {
		t.Errorf("RED: env.TARGET_TOKENS is taken beside the value: %s", out)
	}
}
