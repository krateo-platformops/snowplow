//go:build integration

package chartcrd

import (
	"context"
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// twoCopiesKind hands what the chart renders for two copies to a real API server: a server-side dry run, then the
// objects themselves, because only a stored object shows that no field was dropped. It runs on the cluster of
// TestIssue657_Kind_CrdgenCRDAdmittedAndRulesEnforced.
func twoCopiesKind(t *testing.T, ctx context.Context, cfg *rest.Config) {
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	dep, budgets := renderCopies(t, "--set", "replicaCount=2")
	if len(budgets) != 1 {
		t.Fatalf("%d PodDisruptionBudgets for two copies, want 1", len(budgets))
	}
	dryRun := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}, FieldValidation: metav1.FieldValidationStrict}
	create := metav1.CreateOptions{FieldValidation: metav1.FieldValidationStrict}
	deployments, pdbs := cs.AppsV1().Deployments("default"), cs.PolicyV1().PodDisruptionBudgets("default")

	if _, err := deployments.Create(ctx, dep, dryRun); err != nil {
		t.Fatalf("server-side dry run refused the Deployment for two copies: %v", err)
	}
	if _, err := pdbs.Create(ctx, &budgets[0], dryRun); err != nil {
		t.Fatalf("server-side dry run refused the PodDisruptionBudget: %v", err)
	}
	stored, err := deployments.Create(ctx, dep, create)
	if err != nil {
		t.Fatalf("create the Deployment: %v", err)
	}
	if !reflect.DeepEqual(stored.Spec.Template.Spec.TopologySpreadConstraints, dep.Spec.Template.Spec.TopologySpreadConstraints) {
		t.Errorf("stored spread %+v, rendered %+v", stored.Spec.Template.Spec.TopologySpreadConstraints, dep.Spec.Template.Spec.TopologySpreadConstraints)
	}
	if _, err := pdbs.Create(ctx, &budgets[0], create); err != nil {
		t.Fatalf("create the PodDisruptionBudget: %v", err)
	}
}
