package cache

// upstream_text_1684_test.go — #1684, per site of this package:
//
//   - the reflector watch-error handlers (servable.go per-GVR, controller_health,
//     secrets) receive the apiserver's StatusError (a conversion webhook or an
//     aggregated API answers with free text): status, reason, digest and service
//     accounts on the line, never the text;
//   - the SetWatchErrorHandler failure (servable.go:~135) is client-go's own
//     "informer has already started": proved by driving a started informer. No
//     apiserver Status can reach it, so it stays on redact.Err.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/informers"
	clientcache "k8s.io/client-go/tools/cache"
)

const sa1684 = "system:serviceaccount:krateo-system:snowplow"

func statusErr1684(msg string) error {
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status: metav1.StatusFailure, Code: 403, Reason: metav1.StatusReasonForbidden, Message: msg}}
}

func TestWatchErrorHandlers1684_NoUpstreamText(t *testing.T) {
	const who = "alice-1684@corp.example"
	t.Setenv("CACHE_ENABLED", "true")
	for _, h := range []struct {
		name  string
		line  string
		build func(t *testing.T) func(*clientcache.Reflector, error)
		reset func()
	}{
		{"per-GVR (servable.go)", "cache.watch.broken", func(t *testing.T) func(*clientcache.Reflector, error) {
			rw := newSyntheticRemoveWatcher(t, obsGVR())
			t.Cleanup(rw.Stop)
			return rw.watchErrorHandlerFor(obsGVR())
		}, func() {}},
		{"controller_health", "cache.controller_health.watch.broken", func(*testing.T) func(*clientcache.Reflector, error) {
			controllerHealthWatchErrorLogged.Store(false)
			return controllerHealthWatchErrorHandler()
		}, func() { controllerHealthWatchErrorLogged.Store(false) }},
		{"secrets", "cache.secrets.watch.broken", func(*testing.T) func(*clientcache.Reflector, error) {
			secretsWatchBrokenAt.Store(nil)
			return secretsWatchErrorHandler(func() string { return "" })
		}, func() { secretsWatchBrokenAt.Store(nil) }},
	} {
		for _, c := range []struct{ name, msg, leak string }{
			{"unquoted user", `conversion webhook "conv.corp" failed: user ` + who + ` may not read this`, who},
			{"requested by", `aggregated API refused: requested by ` + who, who},
			{"username=", `denied: username=alice-1684 is not allowed`, "alice-1684"},
			{"user and service account", `denied for ` + sa1684 + `; requested by ` + who, who},
		} {
			t.Run(h.name+"/"+c.name, func(t *testing.T) {
				ResetInformerWatchStatsForTest()
				t.Cleanup(ResetInformerWatchStatsForTest)
				t.Cleanup(h.reset)
				handler := h.build(t)

				var buf wcSyncBuf
				prev := slog.Default()
				slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
				defer slog.SetDefault(prev)
				handler(nil, statusErr1684(c.msg))

				out := buf.String()
				if !strings.Contains(out, h.line) {
					t.Fatalf("SETUP: %s was not logged: %s", h.line, out)
				}
				for _, frag := range []string{c.leak, c.msg, "may not read", "requested by", "is not allowed"} {
					if strings.Contains(out, frag) {
						t.Errorf("RED #1684: a log line carries upstream text %q:\n%s", frag, out)
					}
				}
				sum := sha256.Sum256([]byte(c.msg))
				if want := hex.EncodeToString(sum[:])[:12]; !strings.Contains(out, `"msg_sha256":"`+want+`"`) {
					t.Errorf("the digest is missing or wrong, want %s:\n%s", want, out)
				}
				for _, want := range []string{`"status":403`, `"reason":"Forbidden"`} {
					if !strings.Contains(out, want) {
						t.Errorf("the line lacks %s:\n%s", want, out)
					}
				}
				hasSA := strings.Contains(out, `"service_accounts":"`+sa1684+`"`)
				if strings.Contains(c.msg, "system:serviceaccount:") != hasSA {
					t.Errorf("service_accounts (#1199): present=%v:\n%s", hasSA, out)
				}
			})
		}
	}
}

// fakeGenericInformer1684 lends a real, started shared informer to
// setWatchErrorHandlerLocked.
type fakeGenericInformer1684 struct {
	inf clientcache.SharedIndexInformer
}

func (f fakeGenericInformer1684) Informer() clientcache.SharedIndexInformer { return f.inf }
func (f fakeGenericInformer1684) Lister() clientcache.GenericLister         { return nil }

var _ informers.GenericInformer = fakeGenericInformer1684{}

// The only error SetWatchErrorHandler returns is client-go's constant "informer
// has already started": driven on a real started informer, it is not a Status
// (no apiserver text reaches it), and the line carries exactly that text.
func TestSetWatchErrorHandlerError_1684_IsClientGoOwnConstant(t *testing.T) {
	lw := &clientcache.ListWatch{
		ListFunc: func(metav1.ListOptions) (runtime.Object, error) { return &unstructured.UnstructuredList{}, nil },
		WatchFunc: func(metav1.ListOptions) (watch.Interface, error) {
			return watch.NewFake(), nil
		},
	}
	inf := clientcache.NewSharedIndexInformer(lw, &unstructured.Unstructured{}, 0, clientcache.Indexers{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go inf.Run(ctx.Done())
	deadline := time.Now().Add(10 * time.Second)
	for !inf.HasSynced() {
		if time.Now().After(deadline) {
			t.Fatal("SETUP: the informer never started")
		}
		time.Sleep(10 * time.Millisecond)
	}

	err := inf.SetWatchErrorHandler(func(*clientcache.Reflector, error) {})
	if err == nil {
		t.Fatal("SETUP: a started informer must refuse a new watch error handler")
	}
	var st apierrors.APIStatus
	if errors.As(err, &st) || err.Error() != "informer has already started" {
		t.Fatalf("the error is not client-go's own constant: %T %q", err, err)
	}

	var buf wcSyncBuf
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(prev)
	(&ResourceWatcher{}).setWatchErrorHandlerLocked(context.Background(), obsGVR(), fakeGenericInformer1684{inf}, nil, false)
	if out := buf.String(); !strings.Contains(out, "cache.watch.set_error_handler_failed") ||
		!strings.Contains(out, `"err":"informer has already started"`) {
		t.Fatalf("the failure line must carry the constant text: %s", out)
	}
}
