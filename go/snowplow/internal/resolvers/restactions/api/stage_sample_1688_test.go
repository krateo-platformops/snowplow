package api

// stage_sample_1688_test.go (#1688): what the resolver records in the stage-error
// sink for a failed stage. An upstream Status (absence answer, the dial's failure
// shaping) and an error are recorded without their message.

import (
	"errors"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestStageSamples1688_RecordNoUpstreamMessage(t *testing.T) {
	const who = "bob-1688@corp.example"
	msg := "conversion webhook refused: user " + who + " may not read"
	st := &apierrors.StatusError{ErrStatus: metav1.Status{
		Status: metav1.StatusFailure, Code: 403, Reason: metav1.StatusReasonForbidden, Message: msg}}
	for name, sample := range map[string]stageSample{
		"statusSample":        statusSample(403, "Forbidden", msg),
		"errSample":           errSample(st),
		"errSample (wrapped)": errSample(errors.Join(errors.New("fetch"), st)),
	} {
		t.Run(name, func(t *testing.T) {
			sink := &cache.StageErrorSink{}
			recordSample1688(sample, sink, "stage-a")
			stage, smp := sink.Sample()
			got := smp.LogAttr().Value.String()
			if stage != "stage-a" || !strings.Contains(got, "status=403") {
				t.Fatalf("SETUP: stage=%q sample=%q", stage, got)
			}
			for _, frag := range []string{who, "may not read", "conversion webhook"} {
				if strings.Contains(got, frag) {
					t.Errorf("RED #1688: the sink sample carries upstream text %q: %s", frag, got)
				}
			}
		})
	}
	sink := &cache.StageErrorSink{}
	recordSample1688(ownSample("the request ended before every item was dispatched"), sink, "s")
	if _, smp := sink.Sample(); !strings.Contains(smp.Own, "request ended") {
		t.Errorf("snowplow's own text is recorded as is: %+v", smp)
	}
}

// recordSample1688 writes a sample the way recordItemErrorAs does.
func recordSample1688(s stageSample, sink *cache.StageErrorSink, id string) {
	switch {
	case s.err != nil:
		sink.BumpErr(id, s.err)
	case s.status:
		sink.BumpStatus(id, s.code, s.reason, s.msg)
	default:
		sink.Bump(id, s.own)
	}
}
