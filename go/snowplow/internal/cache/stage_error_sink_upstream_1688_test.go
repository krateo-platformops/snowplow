package cache

// stage_error_sink_upstream_1688_test.go (#1688): the stage-error sink's sample is
// logged later ("stage error during refresh; declining to overwrite good entry"),
// so what the sink records is what a line says. An upstream Status is recorded as
// status, reason, digest and service accounts; an error as its Status values or
// its scrubbed text; never a message.

import (
	"errors"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestStageErrorSinkSample1688_NeverRecordsAnUpstreamMessage(t *testing.T) {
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
		{"BumpErr (wrapped with %w)", func(s *StageErrorSink) { s.BumpErr("stage", errors.Join(errors.New("get"), st)) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := &StageErrorSink{}
			c.bump(s)
			stage, got := s.Sample()
			if stage != "stage" {
				t.Fatalf("SETUP: stage = %q", stage)
			}
			for _, frag := range []string{who, "alice-1688", "may not write", "requested by", "admission webhook"} {
				if strings.Contains(got, frag) {
					t.Errorf("RED #1688: the sample carries upstream text %q: %s", frag, got)
				}
			}
			for _, want := range []string{"status=403", "reason=Forbidden", "msg_sha256=", "service_accounts=" + sa} {
				if !strings.Contains(got, want) {
					t.Errorf("the sample lacks %s: %s", want, got)
				}
			}
		})
	}
	// snowplow's own error: its scrubbed text, as UpstreamErr would log it
	s := &StageErrorSink{}
	s.BumpErr("stage", errors.New("dial tcp: connection refused"))
	if _, got := s.Sample(); !strings.Contains(got, "connection refused") || strings.Contains(got, "status=") {
		t.Errorf("an own error is recorded as its text: %q", got)
	}
}
