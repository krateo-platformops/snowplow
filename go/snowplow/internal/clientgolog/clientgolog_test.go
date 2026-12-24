package clientgolog_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/clientgolog"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/rest"
	clientcache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	utiltrace "k8s.io/utils/trace"
)

// quoted is what the API server's answers of these tests say; no line may.
const quoted = "zz-person-a"

func TestMain(m *testing.M) {
	clientgolog.Install() // once, before any goroutine logs
	os.Exit(m.Run())
}

type capture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *capture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

func (c *capture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

// line waits up to 10 s for a record whose text holds every part.
func (c *capture) line(t *testing.T, parts ...string) map[string]any {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
	next:
		for _, l := range strings.Split(c.String(), "\n") {
			for _, p := range parts {
				if !strings.Contains(l, p) {
					continue next
				}
			}
			var rec map[string]any
			if json.Unmarshal([]byte(l), &rec) == nil {
				return rec
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("RED: no line with %q; it vanished or lost what an operator needs:\n%s", parts, c.String())
		}
	}
}

// atWarn captures slog at LOG_LEVEL=warn, the level at which nothing useful may
// be lost, and holds that no line has the API server's text.
func atWarn(t *testing.T) *capture {
	t.Helper()
	c := &capture{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(c, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() {
		slog.SetDefault(prev)
		if s := c.String(); strings.Contains(s, quoted) {
			t.Errorf("RED: a line carries the API server's text:\n%s", s)
		}
	})
	return c
}

func refused() error { return apierrors.NewBadRequest("cannot store " + quoted) }

func TestKlogLines(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name  string
		write func()
		want  []string
	}{
		{"a failed list, client-go's default handler", func() {
			utilruntime.HandleErrorWithContext(ctx, fmt.Errorf("failed to list *v1.Pod: %w", refused()), "Failed to watch", "reflector", "r1", "type", "*v1.Pod")
		}, []string{`"level":"ERROR"`, `"msg":"client-go error"`, `"what":"Failed to watch"`, `"status":400`, `"reason":"BadRequest"`, `"msg_sha256":"`, `"type":"*v1.Pod"`, `"reflector":"r1"`}},
		{"a watch that ended with an error", func() {
			klog.FromContext(ctx).Info("Warning: watch ended with error", "reflector", "r2", "type", "*v1.Pod", "err", refused())
		}, []string{`"level":"WARN"`, `"what":"Warning: watch ended with error"`, `"status":400`, `"reflector":"r2"`}},
		{"a Status copied into a new error", func() {
			utilruntime.HandleError(fmt.Errorf("couldn't get resource list for x/v1: %v", refused()))
		}, []string{`"level":"ERROR"`, `"what":"Unhandled Error"`, `text withheld (digest `}},
		{"an object of the server", func() {
			klog.ErrorS(nil, "Unable to understand watch event", "event", map[string]string{"user": quoted}, "key", "ns/"+quoted, "count", 3)
		}, []string{`"what":"Unable to understand watch event"`, `"event":"withheld (map[string]string)"`, `"key":"text withheld (digest `, `"count":3`, `"source":"clientgolog_test.go:`}},
		{"a formatted error", func() { klog.Errorf("failed to list data: %v", refused()) },
			[]string{`"level":"ERROR"`, `"what":"text withheld (digest `, `"source":"clientgolog_test.go:`}},
		{"a formatted warning", func() { klog.Warningf("falling back: %v", refused()) },
			[]string{`"level":"WARN"`, `"what":"text withheld (digest `, `"source":"clientgolog_test.go:`}},
		{"a slow list", func() {
			tr := utiltrace.New("Reflector ListAndWatch", utiltrace.Field{Key: "name", Value: "r3"})
			time.Sleep(5 * time.Millisecond)
			tr.Step("Objects listed", utiltrace.Field{Key: "error", Value: refused()})
			tr.LogIfLong(time.Millisecond)
		}, []string{`"level":"WARN"`, `"what":"slow: Reflector ListAndWatch"`, `"total_ms":`}},
	} {
		t.Run(c.name, func(t *testing.T) {
			out := atWarn(t)
			c.write()
			out.line(t, c.want...)
		})
	}
}

// client-go's own reflector, whose informer has a handler: what the reflector
// itself prints about a watch the API server ended.
func TestReflectorsOwnLine(t *testing.T) {
	out := atWarn(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "" {
			_, _ = io.WriteString(w, `{"kind":"ConfigMapList","apiVersion":"v1","metadata":{"resourceVersion":"1"},"items":[]}`)
			return
		}
		_, _ = io.WriteString(w, `{"type":"ERROR","object":{"kind":"Status","apiVersion":"v1","status":"Failure","message":"cannot watch for `+quoted+`","reason":"BadRequest","code":400}}`+"\n")
	}))
	defer srv.Close()
	client, err := credhttp.Kubernetes(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	inf := informers.NewSharedInformerFactory(client, 0).Core().V1().ConfigMaps().Informer()
	if err := inf.SetWatchErrorHandler(func(*clientcache.Reflector, error) {}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); inf.RunWithContext(ctx) }()
	defer func() { cancel(); <-done }()

	rec := out.line(t, `"what":"Warning: watch ended with error"`)
	e, _ := rec["err"].(map[string]any)
	if rec["level"] != "WARN" || e["status"] != float64(400) || e["reason"] != "BadRequest" {
		t.Errorf("RED: want a WARN with the status and the reason, got %v", rec)
	}
}

func TestWarningHeader(t *testing.T) {
	out := atWarn(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Warning", `299 - "the object of `+quoted+` is odd"`)
		_, _ = io.WriteString(w, `{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"x","namespace":"y"}}`)
	}))
	defer srv.Close()
	client, err := credhttp.Kubernetes(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.CoreV1().ConfigMaps("y").Get(context.Background(), "x", metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	out.line(t, `"level":"WARN"`, `"msg":"the API server's answer has a warning"`, `"warning":"text withheld (digest `)
}

func TestWatchErrors(t *testing.T) {
	out := atWarn(t)
	h := clientgolog.WatchErrors("some.watch.error", "the effect")
	for _, quiet := range []error{io.EOF, io.ErrUnexpectedEOF, apierrors.NewResourceExpired(quoted), apierrors.NewGone(quoted)} {
		h(context.Background(), nil, quiet)
	}
	if s := out.String(); s != "" {
		t.Errorf("RED: a watch that ended normally is logged as a failure:\n%s", s)
	}
	h(context.Background(), nil, fmt.Errorf("failed to list: %w", refused()))
	out.line(t, `"level":"ERROR"`, `"msg":"some.watch.error"`, `"status":400`, `"effect":"the effect"`)
	h(context.Background(), nil, errors.New("copied: "+quoted))
	out.line(t, `"level":"ERROR"`, `text withheld (digest `)
}
