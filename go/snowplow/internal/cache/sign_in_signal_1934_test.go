package cache

// sign_in_signal_1934_test.go — #1934: the signal open streams wait on fires
// for an end of a sign-in this process had not seen, and for nothing else; and
// the Secrets informer's transform keeps the annotation it is read from.

import (
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func s1934Snap(validAfter map[string]string) *SecretsSnapshot {
	by := map[string]*corev1.Secret{}
	for n, v := range validAfter {
		s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: n}}
		if v != "" {
			s.Annotations = map[string]string{endpoints.ValidAfterAnnotation: v}
		}
		by[n] = s
	}
	return &SecretsSnapshot{ByName: by}
}

func TestIssue1934_SignalFiresOnANewEndOnly(t *testing.T) {
	const t1, t2 = "2026-12-23T10:00:00Z", "2026-12-23T11:00:00Z"
	for _, c := range []struct {
		name       string
		prev, next *SecretsSnapshot
		want       bool
	}{
		{"an ordinary sign-in", s1934Snap(map[string]string{"a": ""}), s1934Snap(map[string]string{"a": "", "b": ""}), false},
		{"the annotation is written", s1934Snap(map[string]string{"a": ""}), s1934Snap(map[string]string{"a": t1}), true},
		{"it is kept at the next sign-in", s1934Snap(map[string]string{"a": t1}), s1934Snap(map[string]string{"a": t1}), false},
		{"ended again", s1934Snap(map[string]string{"a": t1}), s1934Snap(map[string]string{"a": t2}), true},
		{"a new Secret carries it", s1934Snap(map[string]string{}), s1934Snap(map[string]string{"a": t1}), true},
		{"the first snapshot carries it", nil, s1934Snap(map[string]string{"a": t1}), true},
		{"the Secret is deleted", s1934Snap(map[string]string{"a": t1}), s1934Snap(map[string]string{}), false},
		{"no snapshot", s1934Snap(map[string]string{"a": t1}), nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			ResetSecretsSnapshotForTest()
			t.Cleanup(ResetSecretsSnapshotForTest)
			PublishSecretsSnapshotForTest(c.prev)
			moved := SignInEndsMoved()
			PublishSecretsSnapshotForTest(c.next)
			fired := false
			select {
			case <-moved:
				fired = true
			default:
			}
			if fired != c.want {
				t.Fatalf("signal fired = %v, want %v", fired, c.want)
			}
		})
	}
}

// The store the readers see keeps the annotation.
func TestIssue1934_TransformKeepsTheEndOfTheSignIn(t *testing.T) {
	in := s1934Snap(map[string]string{"a": "2026-12-23T10:00:00Z"}).ByName["a"]
	in.Annotations[lastAppliedConfigAnnotation] = "{}"
	in.Data = map[string][]byte{"not-read": []byte("x")}
	out, err := transformSecretForCache(in)
	if err != nil {
		t.Fatal(err)
	}
	if got := out.(*corev1.Secret).Annotations[endpoints.ValidAfterAnnotation]; got != "2026-12-23T10:00:00Z" {
		t.Fatalf("the transform dropped the annotation; got %q", got)
	}
}
