package cache

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/redact"
)

// The line of a failed background refresh names the stored part: the type, the
// namespace and the name of its RESTAction or widget. It never holds what the
// part's key says about a person, nor the namespace and the name out of a
// step's rendered path, which can be a person's.
func TestRefreshFailedLine_NamesThePartAndNobody(t *testing.T) {
	defer withCleanRefresher(t, 1, 1)()
	r := refresherSingleton()
	const gvr = "templates.krateo.io/v1, Resource=restactions"

	for _, class := range []string{"restactions", "widgets", CacheEntryClassWidgetContent, CacheEntryClassRAFullList, CacheEntryClassApistage} {
		t.Run(class, func(t *testing.T) {
			in := ResolvedKeyInputs{
				CacheEntryClass: class, Group: "templates.krateo.io", Version: "v1", Resource: "restactions",
				Namespace: "team-a", Name: "list-of-things",
				BindingUID: "C:binding-of-mallory", RepresentativeUsername: "mallory", RepresentativeGroups: []string{"mallorys-group"},
				Extras: map[string]any{"q": "asked-by-mallory"}, Query: "labelSelector=owner%3Dmallory",
			}
			wantNamespace, wantName := in.Namespace, in.Name
			if class == CacheEntryClassApistage {
				in.Namespace, in.Name = "home-of-mallory", "mallory"
				wantNamespace, wantName = redact.Redacted, redact.Redacted
			}
			RegisterRefreshFunc(class, func(context.Context, string, ResolvedKeyInputs) error { return errors.New("the read failed") })
			var logs wcSyncBuf
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
			err := r.processOne(context.Background(), "key-of-the-part", &ResolvedEntry{RawJSON: []byte(`{}`), Inputs: &in}, true)
			slog.SetDefault(prev)
			if err == nil {
				t.Fatal("setup: the refresh did not fail")
			}

			out := strings.TrimSpace(logs.String())
			var line map[string]any
			if err := json.Unmarshal([]byte(out), &line); err != nil {
				t.Fatalf("want one line, got %q (%v)", out, err)
			}
			for k, want := range map[string]string{
				"level": "WARN", "msg": "refresher.refresh_failed", "handler_kind": class, "key_hash": "key-of-the-part",
				"gvr": gvr, "namespace": wantNamespace, "name": wantName,
			} {
				if line[k] != want {
					t.Errorf("RED: %s = %v, want %q: %s", k, line[k], want, out)
				}
			}
			if strings.Contains(out, "mallory") {
				t.Errorf("RED: the line names a person: %s", out)
			}
		})
	}
}
