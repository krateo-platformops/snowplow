//go:build unit || integration

package chartcrd

// two_copies_chart_test.go — what the chart renders for one copy and for more than one: a PodDisruptionBudget and a
// preference for different machines and zones only when the values ask for several copies.

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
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

// ownAffinity is an affinity somebody sets in the values: it replaces the chart's.
const ownAffinity = `affinity={"nodeAffinity":{"preferredDuringSchedulingIgnoredDuringExecution":[{"weight":1,"preference":{"matchExpressions":[{"key":"own","operator":"Exists"}]}}]}}`

var ownAffinityWant = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
	Weight:     1,
	Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "own", Operator: corev1.NodeSelectorOpExists}}},
}}}}

// apartByMachineAndZone checks the chart's own affinity: two preferences, one by machine and one by zone, each over
// the Deployment's pods of one version, and nothing required.
func apartByMachineAndZone(t *testing.T, dep *appsv1.Deployment) {
	t.Helper()
	a := dep.Spec.Template.Spec.Affinity
	if a == nil || a.PodAntiAffinity == nil || a.NodeAffinity != nil || a.PodAffinity != nil {
		t.Fatalf("affinity %+v, want a pod anti-affinity alone", a)
	}
	if n := len(a.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution); n != 0 {
		t.Fatalf("%d required terms, want none: with one machine every copy must still start", n)
	}
	var keys []string
	for _, w := range a.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
		term := w.PodAffinityTerm
		keys = append(keys, term.TopologyKey)
		if w.Weight != 100 || !reflect.DeepEqual(term.LabelSelector, dep.Spec.Selector) || !reflect.DeepEqual(term.MatchLabelKeys, []string{"pod-template-hash"}) {
			t.Errorf("term %s: weight %d over %v by %v, want 100 over the Deployment's pods of one version", term.TopologyKey, w.Weight, term.LabelSelector, term.MatchLabelKeys)
		}
	}
	if !reflect.DeepEqual(keys, []string{"kubernetes.io/hostname", "topology.kubernetes.io/zone"}) {
		t.Errorf("preferences over %v, want machine and zone", keys)
	}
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
		{"own affinity, one copy", []string{"--set-json", ownAffinity}, false},
		{"own affinity, two copies", []string{"--set-json", ownAffinity, "--set", "replicaCount=2"}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			dep, budgets := renderCopies(t, c.args...)
			if n := len(dep.Spec.Template.Spec.TopologySpreadConstraints); n != 0 {
				t.Fatalf("%d topologySpreadConstraints, want none: they would switch off the cluster's default spread", n)
			}
			own := slices.Contains(c.args, ownAffinity)
			aff := dep.Spec.Template.Spec.Affinity
			if own {
				if !reflect.DeepEqual(aff, ownAffinityWant) {
					t.Fatalf("affinity %+v, want the values' own and nothing else", aff)
				}
			} else if !c.several && aff != nil {
				t.Fatalf("one copy renders affinity %+v, want none", aff)
			}
			if !c.several {
				if len(budgets) != 0 {
					t.Fatalf("one copy renders %d PodDisruptionBudgets, want none", len(budgets))
				}
				return
			}
			if len(budgets) != 1 {
				t.Fatalf("several copies render %d PodDisruptionBudgets, want 1", len(budgets))
			}
			if !own {
				apartByMachineAndZone(t, dep)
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
		})
	}
}
