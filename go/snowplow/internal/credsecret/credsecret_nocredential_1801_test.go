package credsecret

// credsecret_nocredential_1801_test.go — #1801: a session or step-up Secret the
// token's user owns but which holds no credential material (authn#196 strips an
// expired person's certificate and key and keeps the CA, server URL, proxy URL
// and metadata) is NoCredential, never Held. plumbing's endpoints.OwnsSecret is
// true for it by design (annotation, no certificate); Check is the one place
// that asks the second question, for every reader.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/testsupport/delegatedcred"
)

const nc1801User = "nc1801-user"

// nc1801Secret is an owned (annotated) credential Secret with data.
func nc1801Secret(name string, data map[string]string) *corev1.Secret {
	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns",
		Annotations: map[string]string{endpoints.UsernameAnnotation: nc1801User}}, Data: map[string][]byte{}}
	for k, v := range data {
		s.Data[k] = []byte(v)
	}
	return s
}

// The non-credential keys authn keeps after a strip.
var nc1801Kept = map[string]string{
	"server-url":                 "https://k8s.example",
	"certificate-authority-data": "Q0E=",
	"proxy-url":                  "http://proxy.example",
	"insecure":                   "false",
	"debug":                      "false",
}

func nc1801With(extra map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range nc1801Kept {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

func TestIssue1801_Check_OwnedWithoutCredentialIsNoCredential(t *testing.T) {
	cases := []struct {
		name  string
		extra map[string]string
		want  Outcome
	}{
		{"stripped: CA, server and proxy only", nil, NoCredential},
		{"empty token", map[string]string{"token": ""}, NoCredential},
		{"a key without a certificate", map[string]string{"client-key-data": "a2V5"}, NoCredential},
		{"a username without a password", map[string]string{"username": "u"}, NoCredential},
		{"incomplete AWS keys", map[string]string{"aws-access-key": "a", "aws-secret-key": "s", "aws-region": "r"}, NoCredential},
		{"a token", map[string]string{"token": "t"}, Held},
		{"a basic-auth password", map[string]string{"username": "u", "password": "p"}, Held},
		{"complete AWS keys", map[string]string{"aws-access-key": "a", "aws-secret-key": "s", "aws-region": "r", "aws-service": "x"}, Held},
		// A value that is only white space is no credential: the apiserver
		// reads `Bearer   ` as none, so the request would go out anonymous.
		{"a white-space token", map[string]string{"token": " \t\n "}, NoCredential},
		{"a white-space password", map[string]string{"username": "u", "password": "  "}, NoCredential},
		{"a white-space AWS access key", map[string]string{"aws-access-key": " ", "aws-secret-key": "s", "aws-region": "r", "aws-service": "x"}, NoCredential},
		{"a white-space AWS secret key", map[string]string{"aws-access-key": "a", "aws-secret-key": "\t", "aws-region": "r", "aws-service": "x"}, NoCredential},
		{"a white-space AWS region", map[string]string{"aws-access-key": "a", "aws-secret-key": "s", "aws-region": "  ", "aws-service": "x"}, NoCredential},
		{"a white-space AWS service", map[string]string{"aws-access-key": "a", "aws-secret-key": "s", "aws-region": "r", "aws-service": "\n"}, NoCredential},
		{"a token padded with white space", map[string]string{"token": " t\n"}, Held},
	}
	for _, kind := range []struct {
		name   string
		groups []string
	}{{"session", nil}, {"step-up", []string{StepUpGroup}}} {
		cred := Select(jwtutil.UserInfo{Username: nc1801User, Groups: kind.groups}, time.Time{})
		for _, c := range cases {
			sec := nc1801Secret(cred.Names[0], nc1801With(c.extra))
			if got := cred.Check(sec, time.Now()); got != c.want {
				t.Errorf("%s/%s: Check = %s, want %s", kind.name, c.name, got, c.want)
			}
			// Ownership is still asked first: someone else's Secret stays
			// NotOwned, whatever it holds.
			sec.Annotations[endpoints.UsernameAnnotation] = "nc1801-other"
			if got := cred.Check(sec, time.Now()); got != NotOwned {
				t.Errorf("%s/%s, another user's: Check = %s, want not-owned", kind.name, c.name, got)
			}
		}
	}
	if NoCredential.String() != "no-credential" {
		t.Errorf("NoCredential.String() = %q", NoCredential.String())
	}
}

// The certificate-and-key pair is credential material: an owned Secret with
// both (its certificate issued to the user) is Held, and with the key removed
// it is NoCredential.
func TestIssue1801_Check_CertificatePairIsACredential(t *testing.T) {
	cred := Select(jwtutil.UserInfo{Username: nc1801User}, time.Time{})
	sec := nc1801Secret(cred.Names[0], nc1801With(nil))
	now := time.Now()
	sec.Data[dataClientCertificate], sec.Data[dataClientKey] = delegatedcred.Certificate(t, nc1801User, nil, now.Add(-time.Minute), now.Add(time.Hour))
	if got := cred.Check(sec, time.Now()); got != Held {
		t.Fatalf("certificate and key: Check = %s, want held", got)
	}
	key := sec.Data[dataClientKey]
	// A key that is only white space is no key (Blank).
	sec.Data[dataClientKey] = []byte(" \r\n\t")
	if got := cred.Check(sec, time.Now()); got != NoCredential {
		t.Fatalf("certificate with a white-space key: Check = %s, want no-credential", got)
	}
	delete(sec.Data, dataClientKey)
	if got := cred.Check(sec, time.Now()); got != NoCredential {
		t.Fatalf("certificate without a key: Check = %s, want no-credential", got)
	}
	// A certificate that is only white space: OwnsSecret already refuses it
	// (it cannot be read), and HoldsCredential says no credential too.
	sec.Data[dataClientKey], sec.Data[dataClientCertificate] = key, []byte(" \n")
	if got := cred.Check(sec, time.Now()); got == Held || HoldsCredential(sec) {
		t.Fatalf("a white-space certificate beside a key: Check = %s, HoldsCredential = %v; want refused, false", got, HoldsCredential(sec))
	}
}

// Every credential field: a value that is only white space counts as empty,
// alone and in the pair or set it completes; padding around a real value does
// not. This is the one place HoldsCredential is stricter than plumbing's
// predicates, which count any non-empty string.
func TestIssue1801_HoldsCredential_WhiteSpaceIsEmpty(t *testing.T) {
	const ws = " \t\r\n "
	for _, c := range []struct {
		name string
		data map[string]string
		want bool
	}{
		{"token", map[string]string{dataToken: ws}, false},
		{"password", map[string]string{"username": "u", dataPassword: ws}, false},
		{"certificate", map[string]string{dataClientCertificate: ws, dataClientKey: "a2V5"}, false},
		{"key", map[string]string{dataClientCertificate: "Y2VydA==", dataClientKey: ws}, false},
		{"AWS access key", map[string]string{dataAwsAccessKey: ws, dataAwsSecretKey: "s", dataAwsRegion: "r", dataAwsService: "x"}, false},
		{"AWS secret key", map[string]string{dataAwsAccessKey: "a", dataAwsSecretKey: ws, dataAwsRegion: "r", dataAwsService: "x"}, false},
		{"AWS region", map[string]string{dataAwsAccessKey: "a", dataAwsSecretKey: "s", dataAwsRegion: ws, dataAwsService: "x"}, false},
		{"AWS service", map[string]string{dataAwsAccessKey: "a", dataAwsSecretKey: "s", dataAwsRegion: "r", dataAwsService: ws}, false},
		{"padded token", map[string]string{dataToken: " t "}, true},
		{"padded certificate and key", map[string]string{dataClientCertificate: "\nY2VydA==\n", dataClientKey: " a2V5"}, true},
		{"padded password", map[string]string{dataPassword: "p\n"}, true},
		{"padded AWS keys", map[string]string{dataAwsAccessKey: " a", dataAwsSecretKey: "s ", dataAwsRegion: "\tr", dataAwsService: "x\n"}, true},
	} {
		if got := HoldsCredential(nc1801Secret("nc1801-ws", nc1801With(c.data))); got != c.want {
			t.Errorf("%s: HoldsCredential = %v, want %v", c.name, got, c.want)
		}
	}
	if !Blank(nil) || !Blank([]byte(" \n")) || Blank([]byte(" x ")) {
		t.Error("Blank: nil and white space are blank, a padded value is not")
	}
}

// The data keys HoldsCredential reads are the ones plumbing's
// endpoints.FromSecret reads: each credential shape, served to the real
// FromSecret, gives an Endpoint whose own predicates agree with
// HoldsCredential. A key spelled differently here would disagree.
func TestHoldsCredential_KeysAreTheOnesPlumbingReads(t *testing.T) {
	shapes := []map[string]string{
		nil,
		{dataToken: "t"},
		{dataClientCertificate: "Y2VydA==", dataClientKey: "a2V5"},
		{dataClientCertificate: "Y2VydA=="},
		{dataClientKey: "a2V5"},
		{"username": "u", dataPassword: "p"},
		{dataPassword: "p"},
		{"username": "u"},
		{dataAwsAccessKey: "a", dataAwsSecretKey: "s", dataAwsRegion: "r", dataAwsService: "x"},
		{dataAwsAccessKey: "a", dataAwsSecretKey: "s", dataAwsRegion: "r"},
	}
	for _, shape := range shapes {
		sec := nc1801Secret("nc1801-endpoint", nc1801With(shape))
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			out := sec.DeepCopy()
			out.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(out)
		}))
		ep, err := endpoints.FromSecret(context.Background(), &rest.Config{Host: srv.URL}, sec.Name, sec.Namespace)
		srv.Close()
		if err != nil {
			t.Fatalf("%v: plumbing FromSecret: %v", shape, err)
		}
		plumbing := ep.HasCertAuth() || ep.HasTokenAuth() || ep.HasBasicAuth() || ep.HasAwsAuth()
		if got := HoldsCredential(sec); got != plumbing {
			t.Errorf("%v: HoldsCredential = %v, plumbing's Endpoint says %v", shape, got, plumbing)
		}
	}
	if HoldsCredential(nil) {
		t.Error("HoldsCredential(nil) = true")
	}
}

// HoldsCredential decides from the bytes and never allocates: Check runs it on
// every authenticated request (the middleware's informer read). Check itself
// adds no allocation to endpoints.OwnsSecret's: for an owned token Secret
// (ownership from the annotation alone) a whole Check is allocation-free; for
// an owned certificate-and-key Secret OwnsSecret parses the certificate
// (plumbing's cost, unchanged by #1801), and Check allocates exactly that.
func TestIssue1801_HoldsCredentialNeverAllocates(t *testing.T) {
	cred := Select(jwtutil.UserInfo{Username: nc1801User}, time.Time{})
	now := time.Now()
	token := nc1801Secret(cred.Names[0], nc1801With(map[string]string{dataToken: "tok"}))
	pair := nc1801Secret(cred.Names[0], nc1801With(nil))
	pair.Data[dataClientCertificate], pair.Data[dataClientKey] = delegatedcred.Certificate(t, nc1801User, nil, now.Add(-time.Minute), now.Add(time.Hour))
	stripped := nc1801Secret(cred.Names[0], nc1801With(nil))
	for _, c := range []struct {
		name string
		sec  *corev1.Secret
		want Outcome
	}{{"token", token, Held}, {"certificate and key", pair, Held}, {"stripped", stripped, NoCredential}} {
		if got := cred.Check(c.sec, now); got != c.want {
			t.Fatalf("PRE %s: Check = %s, want %s", c.name, got, c.want)
		}
		if n := testing.AllocsPerRun(200, func() { _ = HoldsCredential(c.sec) }); n != 0 {
			t.Errorf("%s: HoldsCredential allocates %v times per call, want 0", c.name, n)
		}
		owns := testing.AllocsPerRun(200, func() { _ = endpoints.OwnsSecret(c.sec, nc1801User) })
		check := testing.AllocsPerRun(200, func() { _ = cred.Check(c.sec, now) })
		if check != owns {
			t.Errorf("%s: Check allocates %v times per call, OwnsSecret alone %v: the credential test must add none", c.name, check, owns)
		}
	}
	if n := testing.AllocsPerRun(200, func() { _ = cred.Check(token, now) }); n != 0 {
		t.Errorf("an owned token Secret: Check allocates %v times per call, want 0", n)
	}
}
