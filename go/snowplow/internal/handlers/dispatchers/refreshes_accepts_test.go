package dispatchers

import (
	"net/http/httptest"
	"strings"
	"testing"
)

// The header is on every answer with a refresh key, and on no other: a client sends the key
// of the answer it shows, and only to a snowplow that takes it.
func TestRefreshesAccepts_WithEveryRefreshKey(t *testing.T) {
	for key, want := range map[string]string{strings.Repeat("0a", 32): "key", "": ""} {
		for _, class := range []string{classWidgets, classRestActions, "widgetContent"} {
			rec := httptest.NewRecorder()
			setRefreshKeyHeader(rec, key, class)
			if got := rec.Header().Get("X-Snowplow-Refreshes-Accepts"); got != want {
				t.Errorf("RED: %s, key %q: %q, want %q", class, key, got, want)
			}
		}
	}
}
