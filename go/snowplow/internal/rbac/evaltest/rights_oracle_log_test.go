package evaltest

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// processLog is a log that several goroutines may write while the test reads it.
type processLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *processLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *processLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// Whether a mark is left out is asked for every change and every set of rights, outside any
// request. Such a question writes what the process's log level lets through, to the
// process's log, and nothing beside it.
func TestRightsOracle_AQuestionWritesOnlyToTheProcessLog(t *testing.T) {
	newTestWatcher(t,
		clusterRole("things", rule([]string{"things.krateo.io"}, []string{"things"}, []string{"get"})),
		k423CRB("things", "uid-things", "things", k423User("zz-may")))
	oracle := cache.RightsOracleForTest()
	if oracle == nil {
		t.Fatal("SETUP: no oracle is registered")
	}
	path := filepath.Join(t.TempDir(), "stderr")
	stderr, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	oldStderr, oldLog := os.Stderr, slog.Default()
	os.Stderr = stderr
	t.Cleanup(func() {
		os.Stderr = oldStderr
		slog.SetDefault(oldLog)
		_ = stderr.Close()
	})
	ask := func(level slog.Level) string {
		t.Helper()
		out := &processLog{}
		slog.SetDefault(slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: level})))
		f := cache.RightsFilter{Verb: "get", Group: "things.krateo.io", Resources: []string{"things"}}
		for person, want := range map[string]bool{"zz-may": true, "zz-may-not": false} {
			for range 2 { // the second permit comes from the memo
				if allowed, err := oracle.Allowed(person, nil, f, "things", "ns-a", "x"); err != nil || allowed != want {
					t.Fatalf("SETUP: %s is allowed: %t (%v), want %t", person, allowed, err, want)
				}
			}
		}
		return out.String()
	}
	nothingBeside := func(level slog.Level) {
		t.Helper()
		if raw, err := os.ReadFile(path); err != nil || len(raw) != 0 {
			t.Fatalf("RED: at log level %s the questions wrote %d lines beside the process's log (%v): %s",
				level, bytes.Count(raw, []byte("\n")), err, raw)
		}
	}
	if log := ask(slog.LevelWarn); strings.Contains(log, `"rbac.evaluate"`) {
		t.Errorf("RED: at log level WARN a question is logged: %s", log)
	}
	nothingBeside(slog.LevelWarn)
	if log := ask(slog.LevelDebug); strings.Count(log, `"rbac.evaluate"`) != 4 {
		t.Errorf("RED: at log level DEBUG the four questions are not in the process's log: %s", log)
	}
	nothingBeside(slog.LevelDebug)
}
