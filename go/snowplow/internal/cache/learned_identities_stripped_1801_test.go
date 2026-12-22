package cache

// learned_identities_stripped_1801_test.go — #1801: authn (authn#196) may strip
// an expired person's credential from their session Secret instead of deleting
// it, leaving the CA, server URL, proxy URL and metadata, and marking it with
// credsecret.StrippedAtAnnotation. The learned-identity scan:
//
//   - counts such a Secret as STRIPPED, never as unparseable: an expected strip
//     must not raise the format-drift signal;
//   - detaches its class, as before (no prewarm for an expired person);
//   - still counts a Secret with no certificate and NO marker as unparseable
//     (format drift), and judges one with the marker AND a certificate by its
//     certificate.

import (
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/credsecret"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// li1801Stripped is name as authn leaves it after a strip: no certificate, no
// key, the marker set.
func li1801Stripped(name, rv string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, ResourceVersion: rv,
			Annotations: map[string]string{credsecret.StrippedAtAnnotation: "2026-01-01T00:00:00Z"}},
		Data: map[string][]byte{
			"server-url":                 []byte("https://k8s.example"),
			"certificate-authority-data": []byte("Q0E="),
			"proxy-url":                  []byte("http://proxy.example"),
		},
	}
}

func TestLearned1801_StrippedSecretCountedApartAndDetached(t *testing.T) {
	liHooked(t)
	nb := time.Now().Add(-time.Hour).Truncate(time.Second)
	name := credsecret.SessionNames("li1801-ann")[0]

	// The person signed in: a class learned from their certificate.
	SyncLearnedFromSecretsForTest([]*corev1.Secret{liSecret(t, name, "li1801-ann", []string{"devs"}, nb, "1")})
	if r, s, u := LearnedClassCounts(); r != 1 || s != 1 || u != 0 {
		t.Fatalf("PRE: registered/from_secrets/unparseable = %d/%d/%d, want 1/1/0", r, s, u)
	}

	// authn stripped the expired credential: same Secret, new RV, marker set.
	SyncLearnedFromSecretsForTest([]*corev1.Secret{li1801Stripped(name, "2")})
	if r, s, u := LearnedClassCounts(); r != 0 || s != 0 || u != 0 {
		t.Fatalf("after the strip: registered/from_secrets/unparseable = %d/%d/%d, want 0/0/0 "+
			"(the class detached; a stripped Secret is not format drift)", r, s, u)
	}
	if n := LearnedStrippedSecrets(); n != 1 {
		t.Fatalf("stripped = %d, want 1", n)
	}
	if n := LearnedClientconfigSecrets(); n != 1 {
		t.Fatalf("clientconfig Secrets seen = %d, want 1 (the stripped Secret is still a session Secret)", n)
	}

	// An unchanged RV keeps the count (the cached-state branch).
	SyncLearnedFromSecretsForTest([]*corev1.Secret{li1801Stripped(name, "2")})
	if n, u := LearnedStrippedSecrets(), learned.unparseable.Load(); n != 1 || u != 0 {
		t.Fatalf("unchanged RV: stripped=%d unparseable=%d, want 1 and 0", n, u)
	}

	// The next sign-in rewrites it: the marker goes, a certificate comes back.
	SyncLearnedFromSecretsForTest([]*corev1.Secret{liSecret(t, name, "li1801-ann", []string{"devs"}, nb.Add(time.Minute), "3")})
	if r, s, u := LearnedClassCounts(); r != 1 || s != 1 || u != 0 || LearnedStrippedSecrets() != 0 {
		t.Fatalf("after the re-login: registered/from_secrets/unparseable/stripped = %d/%d/%d/%d, want 1/1/0/0",
			r, s, u, LearnedStrippedSecrets())
	}

	// The Secret goes away: nothing stripped is left.
	SyncLearnedFromSecretsForTest(nil)
	if LearnedStrippedSecrets() != 0 {
		t.Fatalf("a vanished Secret is still counted stripped: %d", LearnedStrippedSecrets())
	}
}

func TestLearned1801_NoCertificateWithoutTheMarkerIsStillFormatDrift(t *testing.T) {
	liHooked(t)
	nb := time.Now().Add(-time.Hour).Truncate(time.Second)

	unmarked := li1801Stripped(credsecret.SessionNames("li1801-bob")[0], "1")
	unmarked.Annotations = nil
	// The marker beside a certificate that does not parse: the certificate
	// decides, so it is unparseable.
	markedBadCert := li1801Stripped(credsecret.SessionNames("li1801-cat")[0], "1")
	markedBadCert.Data[clientCertificateDataKey] = []byte("not a certificate")
	// The marker beside a good certificate (a rewrite that left the marker):
	// learned from the certificate, counted neither way.
	markedGoodCert := liSecret(t, credsecret.SessionNames("li1801-dan")[0], "li1801-dan", []string{"devs"}, nb, "1")
	markedGoodCert.Annotations = map[string]string{credsecret.StrippedAtAnnotation: "2026-01-01T00:00:00Z"}

	SyncLearnedFromSecretsForTest([]*corev1.Secret{
		unmarked, markedBadCert, markedGoodCert,
		li1801Stripped(credsecret.SessionNames("li1801-eve")[0], "1"),
	})
	r, s, u := LearnedClassCounts()
	if r != 1 || s != 1 || u != 2 {
		t.Fatalf("registered/from_secrets/unparseable = %d/%d/%d, want 1/1/2 "+
			"(no certificate and no marker, and a bad certificate, are format drift)", r, s, u)
	}
	if n := LearnedStrippedSecrets(); n != 1 {
		t.Fatalf("stripped = %d, want 1 (only the marked Secret with no certificate)", n)
	}
	if got := LearnedIdentitiesSnapshot(); len(got) != 1 || got[0].Username != "li1801-dan" {
		t.Fatalf("learned %+v, want only li1801-dan's class", got)
	}
}

// A step-up Secret is never scanned, stripped or not (#994): it is neither a
// class nor counted.
func TestLearned1801_StrippedStepUpSecretIsNotScanned(t *testing.T) {
	liHooked(t)
	SyncLearnedFromSecretsForTest([]*corev1.Secret{li1801Stripped(credsecret.StepUpNames("li1801-fay")[0], "1")})
	if r, s, u := LearnedClassCounts(); r != 0 || s != 0 || u != 0 || LearnedStrippedSecrets() != 0 || LearnedClientconfigSecrets() != 0 {
		t.Fatalf("a step-up Secret was scanned: %d/%d/%d stripped=%d seen=%d", r, s, u, LearnedStrippedSecrets(), LearnedClientconfigSecrets())
	}
}

// A certificate value that is only white space is no certificate
// (credsecret.Blank, the readers' rule): with the marker the Secret is
// stripped, without it, format drift.
func TestLearned1801_WhiteSpaceCertificateIsNoCertificate(t *testing.T) {
	liHooked(t)
	marked := li1801Stripped(credsecret.SessionNames("li1801-gil")[0], "1")
	marked.Data[clientCertificateDataKey] = []byte(" \n\t ")
	unmarked := li1801Stripped(credsecret.SessionNames("li1801-hal")[0], "1")
	unmarked.Annotations = nil
	unmarked.Data[clientCertificateDataKey] = []byte("  ")
	SyncLearnedFromSecretsForTest([]*corev1.Secret{marked, unmarked})
	if _, _, u := LearnedClassCounts(); u != 1 || LearnedStrippedSecrets() != 1 {
		t.Fatalf("unparseable=%d stripped=%d, want 1 and 1 (the marked white-space certificate is stripped)", u, LearnedStrippedSecrets())
	}
}
