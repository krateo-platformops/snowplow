package main

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/authn"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// A setting that can't be read is an error (main then ends with 1), and nothing of the
// value is in it or in the log.
func TestSetTargetTokens_RefusesWhatItCannotRead(t *testing.T) {
	t.Cleanup(func() { restactionsapi.SetTargetTokens(nil, nil) })
	var out bytes.Buffer
	log := slog.New(slog.NewTextHandler(&out, nil))
	set := func(setting string) error {
		return setTargetTokens(log, setting, "http://snowplow.krateo.svc:8081", "snowplow.krateo", authn.New("http://authn.example.svc", ""))
	}
	if err := set(""); err != nil || out.Len() != 0 {
		t.Fatalf("RED: without a setting: %v, log %q", err, out.String())
	}
	for _, bad := range []string{
		`{"reports.reporting":"http://reports.reporting"}`,
		`[{"address":"reports.reporting","audience":"reports.reporting"}]`,
		`[{"address":"http://reports.reporting","audience":"Reports"}]`,
		`[{"address":"http://snowplow.krateo:8081","audience":"reports.reporting"}]`,
	} {
		err := set(bad)
		if err == nil {
			t.Errorf("RED: snowplow starts with %s", bad)
		} else if strings.Contains(err.Error(), "reports") {
			t.Errorf("RED: the error repeats the value: %v", err)
		}
	}
	if err := set(`[{"address":"http://reports.reporting","audience":"reports.reporting"}]`); err != nil {
		t.Errorf("RED: a good setting is refused: %v", err)
	}
	if !strings.Contains(out.String(), "targets=1") || strings.Contains(out.String(), "reports") {
		t.Errorf("RED: the log: %q", out.String())
	}
}
