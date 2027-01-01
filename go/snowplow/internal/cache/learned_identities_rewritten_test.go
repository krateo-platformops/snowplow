package cache

// learned_identities_rewritten_test.go: a session Secret can be written again without a new
// sign-in (a label, an owner, somebody else's annotation). What the first-login lane does for
// the person goes on, and nothing is prepared a second time. Whatever changes the sign-in
// itself ends it.

import (
	"maps"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	corev1 "k8s.io/api/core/v1"
)

func TestLearned_ASecretWrittenAgainIsTheSameSignIn(t *testing.T) {
	at := time.Now().Add(-time.Hour).Truncate(time.Second)
	key := LearnedClassKey("ann", []string{"devs"})
	annotate := func(name, value string) func(*testing.T, *corev1.Secret) {
		return func(_ *testing.T, sec *corev1.Secret) {
			sec.Annotations = maps.Clone(sec.Annotations)
			sec.Annotations[name] = value
		}
	}
	for name, c := range map[string]struct {
		change func(*testing.T, *corev1.Secret)
		same   bool
	}{
		"nothing but the version":     {func(*testing.T, *corev1.Secret) {}, true},
		"a label":                     {func(_ *testing.T, sec *corev1.Secret) { sec.Labels = map[string]string{"team": "a"} }, true},
		"somebody else's annotation":  {annotate("example.com/seen", "yes"), true},
		"the end of earlier sign-ins": {annotate(endpoints.ValidAfterAnnotation, endpoints.FormatValidAfter(at)), false},
		"the person is blocked":       {annotate("authn.krateo.io/blocked", "2026-12-31T10:00:00Z"), false},
		"a new sign-in": {func(t *testing.T, sec *corev1.Secret) {
			sec.Data = liSecret(t, sec.Name, "ann", []string{"devs"}, at.Add(time.Minute), "0").Data
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			hooks, signIns := liHooked(t), 0
			RegisterFirstLoginHook(func(LearnedIdentity) { signIns++ })
			first := liSecret(t, "ann-clientconfig", "ann", []string{"devs"}, at, "1")
			first.Annotations = map[string]string{"authn.krateo.io/strategy": "oidc"}
			SyncLearnedFromSecretsForTest([]*corev1.Secret{first})
			if *hooks != 1 || signIns != 1 {
				t.Fatalf("SETUP: the sign-in fired %d/%d hooks, want 1/1", *hooks, signIns)
			}
			DrainPendingLearnedClasses()
			SetFirstLoginLaneOwned(key, true)

			again := first.DeepCopy()
			again.ResourceVersion = "2"
			c.change(t, again)
			SyncLearnedFromSecretsForTest([]*corev1.Secret{again})
			if owns := FirstLoginLaneOwns(key); owns != c.same {
				t.Errorf("RED: the lane works on for the same sign-in: %v, want %v", owns, c.same)
			}
			if c.same && (*hooks != 1 || signIns != 1 || len(DrainPendingLearnedClasses()) != 0) {
				t.Errorf("RED: the same sign-in is prepared again (%d/%d hooks)", *hooks, signIns)
			}
			if registered, fromSecrets, _ := LearnedClassCounts(); registered != 1 || fromSecrets != 1 {
				t.Errorf("RED: %d classes, %d of them from a Secret, want 1 and 1", registered, fromSecrets)
			}

			SetFirstLoginLaneOwned(key, true)
			SyncLearnedFromSecretsForTest(nil) // the Secret goes
			if registered, _, _ := LearnedClassCounts(); registered != 0 || FirstLoginLaneOwns(key) {
				t.Errorf("RED: %d classes after the Secret has gone, want 0 and no lane", registered)
			}
		})
	}
}
