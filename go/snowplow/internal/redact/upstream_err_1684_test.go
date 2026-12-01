package redact

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestUpstreamErr_1684(t *testing.T) {
	const sa = "system:serviceaccount:krateo-system:snowplow"
	line := func(a slog.Attr) string {
		var b bytes.Buffer
		slog.New(slog.NewJSONHandler(&b, nil)).Error("m", a)
		return b.String()
	}
	for _, msg := range []string{
		`webhook denied: user alice@corp.com may not read`,
		`requested by alice@corp.com`,
		`username=alice`,
		`User "alice@corp.com" cannot get; ` + sa,
	} {
		st := &apierrors.StatusError{ErrStatus: metav1.Status{Code: 403, Reason: metav1.StatusReasonForbidden, Message: msg}}
		for name, err := range map[string]error{
			"direct":  st,
			"wrapped": fmt.Errorf("get cm: %w", st),
			"joined":  errors.Join(errors.New("other"), st),
		} {
			out := line(UpstreamErr("err", err))
			for _, leak := range []string{"alice", "may not read", "requested by", "webhook"} {
				if strings.Contains(out, leak) {
					t.Errorf("%s: %q leaked: %s", name, leak, out)
				}
			}
			sum := sha256.Sum256([]byte(msg))
			for _, want := range []string{`"status":403`, `"reason":"Forbidden"`, `"msg_sha256":"` + hex.EncodeToString(sum[:])[:12] + `"`} {
				if !strings.Contains(out, want) {
					t.Errorf("%s: missing %s: %s", name, want, out)
				}
			}
			if hasSA := strings.Contains(out, `"service_accounts":"`+sa+`"`); hasSA != strings.Contains(msg, sa) {
				t.Errorf("%s: service_accounts present=%v: %s", name, hasSA, out)
			}
		}
	}
	// A snowplow-own error is logged as its scrubbed text: that is the diagnostic.
	if out := line(UpstreamErr("err", errors.New("dial tcp 10.0.0.1:443: connect: connection refused"))); !strings.Contains(out, "connection refused") {
		t.Errorf("an own error keeps its text: %s", out)
	}
	if out := line(UpstreamErr("err", nil)); !strings.Contains(out, `"err":""`) {
		t.Errorf("nil error: %s", out)
	}
}
