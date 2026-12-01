package cache

// stage_error_sink_upstream_1688_test.go (#1688): the stage-error sink's sample is
// logged later ("stage error during refresh; declining to overwrite good entry"),
// so what the sink records is what a line says, in the one shape: the group err
// {status, reason, msg_sha256, service_accounts} for an upstream Status, a string
// for snowplow's own fault. Never a message.

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/redact"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// declineLine1688 logs a sample the way the refresher and seed decline lines do and
// returns the decoded line and its raw text.
func declineLine1688(t *testing.T, sample redact.UpstreamSample) (map[string]any, string) {
	t.Helper()
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Warn("resolveAndPopulateL1: stage error during refresh; declining to overwrite good entry",
		slog.String("stage_err_stage", "stage"), sample.LogAttr())
	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("not one JSON object: %v: %s", err, buf.String())
	}
	return rec, buf.String()
}

func TestStageErrorSinkSample1688_StatusIsTheErrGroup(t *testing.T) {
	const who = "alice-1688@corp.example"
	const sa = "system:serviceaccount:krateo-system:snowplow"
	msg := "admission webhook denied: user " + who + " may not write; requested by " + who + "; denied for " + sa
	st := &apierrors.StatusError{ErrStatus: metav1.Status{
		Status: metav1.StatusFailure, Code: 403, Reason: metav1.StatusReasonForbidden, Message: msg}}
	for _, c := range []struct {
		name string
		bump func(s *StageErrorSink)
	}{
		{"BumpStatus", func(s *StageErrorSink) { s.BumpStatus("stage", 403, string(metav1.StatusReasonForbidden), msg) }},
		{"BumpErr (a StatusError)", func(s *StageErrorSink) { s.BumpErr("stage", st) }},
		{"BumpErr (wrapped with errors.Join)", func(s *StageErrorSink) { s.BumpErr("stage", errors.Join(errors.New("get"), st)) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := &StageErrorSink{}
			c.bump(s)
			stage, sample := s.Sample()
			if stage != "stage" {
				t.Fatalf("SETUP: stage = %q", stage)
			}
			rec, raw := declineLine1688(t, sample)
			for _, frag := range []string{who, "alice-1688", "may not write", "requested by", "admission webhook"} {
				if strings.Contains(raw, frag) {
					t.Errorf("RED #1688: the line carries upstream text %q: %s", frag, raw)
				}
			}
			g, ok := rec["err"].(map[string]any) // JSONType(Body, 'err') = 'Object'
			if !ok {
				t.Fatalf("err must be a JSON object for a Status, got %T: %s", rec["err"], raw)
			}
			if g["status"] != float64(403) || g["reason"] != "Forbidden" || g["service_accounts"] != sa {
				t.Errorf("err = %v, want status 403, reason Forbidden, service_accounts %s", g, sa)
			}
			if d, _ := g["msg_sha256"].(string); len(d) != 12 {
				t.Errorf("err.msg_sha256 = %v, want a 12-hex digest", g["msg_sha256"])
			}
			if _, top := rec["msg_sha256"]; top {
				t.Errorf("msg_sha256 outside the err group: %s", raw)
			}
		})
	}
}

func TestStageErrorSinkSample1688_OwnFaultIsAString(t *testing.T) {
	for name, bump := range map[string]func(s *StageErrorSink){
		"Bump (own text)":     func(s *StageErrorSink) { s.Bump("stage", "the request ended before every item was dispatched") },
		"BumpErr (own error)": func(s *StageErrorSink) { s.BumpErr("stage", errors.New("dial tcp: connection refused")) },
	} {
		t.Run(name, func(t *testing.T) {
			s := &StageErrorSink{}
			bump(s)
			_, sample := s.Sample()
			rec, raw := declineLine1688(t, sample)
			txt, ok := rec["err"].(string)
			if !ok || txt == "" {
				t.Fatalf("err must be a non-empty string for an own fault, got %T: %s", rec["err"], raw)
			}
		})
	}
}
