//go:build unit || integration

package chartcrd

// two_copies_chart_test.go — what the chart renders for one copy and for more than one: a PodDisruptionBudget and a
// soft spread over machines only when the values ask for several copies.

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"
)

// renderCopies renders the whole chart the way the release workflow does (placeholder versions substituted) and
// returns its Deployment and its PodDisruptionBudgets.
func renderCopies(t *testing.T, args ...string) (*appsv1.Deployment, []policyv1.PodDisruptionBudget) {
	t.Helper()
	helm, err := exec.LookPath("helm")
	if err != nil {
		if os.Getenv("SNOWPLOW_REQUIRE_HELM") == "1" {
			t.Fatal("helm not on PATH and SNOWPLOW_REQUIRE_HELM=1")
		}
		t.Skip("helm not on PATH — NOT RUN: this test needs the rendered chart")
	}
	dst := filepath.Join(t.TempDir(), "snowplow")
	if out, err := exec.Command("cp", "-R", filepath.Dir(chartSchemaPath), dst).CombinedOutput(); err != nil {
		t.Fatalf("copy chart: %v: %s", err, out)
	}
	chartYAML := filepath.Join(dst, "Chart.yaml")
	raw := readFile(t, chartYAML)
	raw = bytes.ReplaceAll(raw, []byte("CHART_VERSION"), []byte("0.0.0"))
	raw = bytes.ReplaceAll(raw, []byte("APP_VERSION"), []byte("0.0.0"))
	if err := os.WriteFile(chartYAML, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := append([]string{"template", "t", dst, "--namespace", "krateo-system"}, args...)
	out, err := exec.Command(helm, cmd...).Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			t.Fatalf("helm template %v: %v\n%s", args, err, exit.Stderr)
		}
		t.Fatalf("helm template %v: %v", args, err)
	}

	var dep *appsv1.Deployment
	var budgets []policyv1.PodDisruptionBudget
	docs := k8syaml.NewYAMLOrJSONDecoder(bytes.NewReader(out), 4096)
	for {
		var doc map[string]any
		if err := docs.Decode(&doc); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("rendered chart does not parse: %v", err)
		}
		if doc == nil {
			continue
		}
		one, err := yaml.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		switch doc["kind"] {
		case "Deployment":
			dep = &appsv1.Deployment{}
			if err := yaml.UnmarshalStrict(one, dep); err != nil {
				t.Fatalf("rendered Deployment: %v", err)
			}
		case "PodDisruptionBudget":
			var b policyv1.PodDisruptionBudget
			if err := yaml.UnmarshalStrict(one, &b); err != nil {
				t.Fatalf("rendered PodDisruptionBudget: %v", err)
			}
			budgets = append(budgets, b)
		}
	}
	if dep == nil {
		t.Fatalf("helm template %v rendered no Deployment", args)
	}
	return dep, budgets
}

func TestTwoCopiesChart(t *testing.T) {
	for _, c := range []struct {
		name    string
		args    []string
		several bool
	}{
		{"default", nil, false},
		{"no copy", []string{"--set", "replicaCount=0"}, false},
		{"one copy", []string{"--set", "replicaCount=1"}, false},
		{"two copies", []string{"--set", "replicaCount=2"}, true},
		{"three copies", []string{"--set", "replicaCount=3"}, true},
		{"autoscaling from two", []string{"--set", "autoscaling.enabled=true", "--set", "autoscaling.minReplicas=2"}, true},
		{"autoscaling from one", []string{"--set", "autoscaling.enabled=true", "--set", "replicaCount=2"}, false},
		{"minimum without autoscaling", []string{"--set", "autoscaling.minReplicas=2"}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			dep, budgets := renderCopies(t, c.args...)
			spread := dep.Spec.Template.Spec.TopologySpreadConstraints
			if !c.several {
				if len(budgets) != 0 || len(spread) != 0 {
					t.Fatalf("one copy renders %d PodDisruptionBudgets and %d spread constraints, want none", len(budgets), len(spread))
				}
				return
			}
			if len(budgets) != 1 || len(spread) != 1 {
				t.Fatalf("several copies render %d PodDisruptionBudgets and %d spread constraints, want one of each", len(budgets), len(spread))
			}
			b := budgets[0]
			if b.APIVersion != "policy/v1" || b.Name != dep.Name || !reflect.DeepEqual(b.Labels, dep.Labels) {
				t.Errorf("PodDisruptionBudget %s %q with labels %v, want policy/v1 named and labelled as the Deployment", b.APIVersion, b.Name, b.Labels)
			}
			if b.Spec.MaxUnavailable == nil || b.Spec.MaxUnavailable.String() != "1" || b.Spec.MinAvailable != nil {
				t.Errorf("budget: maxUnavailable %v, minAvailable %v, want maxUnavailable 1 alone", b.Spec.MaxUnavailable, b.Spec.MinAvailable)
			}
			if !reflect.DeepEqual(b.Spec.Selector, dep.Spec.Selector) {
				t.Errorf("budget selects %v, the Deployment %v", b.Spec.Selector, dep.Spec.Selector)
			}
			s := spread[0]
			if s.MaxSkew != 1 || s.TopologyKey != "kubernetes.io/hostname" || s.WhenUnsatisfiable != corev1.ScheduleAnyway {
				t.Errorf("spread: maxSkew %d, key %q, %q; want 1, kubernetes.io/hostname, ScheduleAnyway", s.MaxSkew, s.TopologyKey, s.WhenUnsatisfiable)
			}
			if !reflect.DeepEqual(s.LabelSelector, dep.Spec.Selector) || !reflect.DeepEqual(s.MatchLabelKeys, []string{"pod-template-hash"}) {
				t.Errorf("spread counts %v by %v, want the Deployment's pods of one version", s.LabelSelector, s.MatchLabelKeys)
			}
		})
	}
}
