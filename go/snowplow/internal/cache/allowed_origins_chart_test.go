package cache

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

// The chart value cors.allowedOrigins becomes CORS_ALLOWED_ORIGINS, and the chart refuses
// the entries that snowplow refuses at its start: both read
// testdata/allowed-origins.json (TestAllowedOrigins_Read is the other half). Rendered by
// the real helm, like the chart tests of #1334.
func TestAllowedOriginsChart(t *testing.T) {
	render := func(values string) (string, string, error) {
		file := filepath.Join(t.TempDir(), "values.yaml")
		if err := os.WriteFile(file, []byte(values), 0o600); err != nil {
			t.Fatal(err)
		}
		out, err := i1334RenderChart(t, "templates/configmap.yaml", "-f", file)
		if err != nil {
			return "", out, err
		}
		var cm corev1.ConfigMap
		if err := yaml.Unmarshal([]byte(out), &cm); err != nil {
			t.Fatalf("the ConfigMap does not parse: %v\n%s", err, out)
		}
		return cm.Data["CORS_ALLOWED_ORIGINS"], out, nil
	}
	list := func(origins []string) string {
		raw, err := json.Marshal(map[string]any{"cors": map[string]any{"allowedOrigins": origins}})
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}

	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "allowed-origins.json"))
	if err != nil {
		t.Fatal(err)
	}
	var lists struct{ Good, Bad [][]string }
	if err := json.Unmarshal(raw, &lists); err != nil {
		t.Fatal(err)
	}
	if len(lists.Good) < 20 || len(lists.Bad) < 50 {
		t.Fatalf("SETUP: only %d good and %d bad lists were read", len(lists.Good), len(lists.Bad))
	}
	for _, l := range lists.Good {
		if got, out, err := render(list(l)); err != nil || got != strings.Join(l, ",") {
			t.Errorf("RED: %q is rendered as %q (%v): %s", l, got, err, out)
		}
	}
	// What only a list can hold: a space or a comma in an entry, and an empty one alone.
	// snowplow's own setting has commas between its entries and may have spaces there.
	bad := append(lists.Bad, []string{""}, []string{" https://portal.example.com"}, []string{"https://portal.example.com "},
		[]string{"https://portal.example.com\n"}, []string{"https://a.example.com,https://b.example.com"})
	for _, l := range bad { // the last entry is the wrong one
		got, out, err := render(list(l))
		if err == nil {
			t.Errorf("RED: %q is accepted, as %q", l, got)
		} else if want := fmt.Sprintf("cors.allowedOrigins: entry %q ", l[len(l)-1]); !strings.Contains(out, want) {
			t.Errorf("RED: %q: the refusal does not name the entry: %s", l, out)
		}
	}

	for _, values := range []string{"{}", "cors: {}", "cors: {allowedOrigins: []}", "cors: {allowedOrigins: null}", "cors: null"} {
		if got, out, err := render(values); err != nil || got != "*" {
			t.Errorf("RED: with %s: CORS_ALLOWED_ORIGINS is %q (%v), want *: %s", values, got, err, out)
		}
	}
	for what, values := range map[string]string{
		"a string":         "cors: {allowedOrigins: 'https://portal.example.com'}",
		"a number":         "cors: {allowedOrigins: [8443]}",
		"an unknown field": "cors: {allowedOrigin: ['https://portal.example.com']}",
	} {
		if _, out, err := render(values); err == nil || !strings.Contains(out, "cors") || !strings.Contains(out, "schema") {
			t.Errorf("RED: the schema takes %s, or does not name the value: %s", what, out)
		}
	}
	if _, out, err := render("env: {CORS_ALLOWED_ORIGINS: '*'}"); err == nil || !strings.Contains(out, "set cors.allowedOrigins") {
		t.Errorf("RED: env.CORS_ALLOWED_ORIGINS is taken beside the value: %s", out)
	}
}
