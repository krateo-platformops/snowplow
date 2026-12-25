package audit

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	metadatafake "k8s.io/client-go/metadata/fake"
	ktesting "k8s.io/client-go/testing"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A namespace informer that cannot list says so at ERROR, without the API
// server's text.
func TestNamespaceReader_AFailedWatchIsLogged(t *testing.T) {
	const quoted = "zz-person-a"
	var out lockedBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&out, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	scheme := runtime.NewScheme()
	if err := metav1.AddMetaToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	client := metadatafake.NewSimpleMetadataClient(scheme)
	refuse := apierrors.NewForbidden(namespacesGVR.GroupResource(), "", &quotedError{quoted})
	client.PrependReactor("list", "namespaces", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, refuse })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartNamespaceReader(ctx, client)

	for deadline := time.Now().Add(10 * time.Second); !strings.Contains(out.String(), "audit.namespaces.watch.error"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("RED: the failed list is not logged:\n%s", out.String())
		}
	}
	s := out.String()
	if !strings.Contains(s, `"level":"ERROR"`) || !strings.Contains(s, `"status":403`) || strings.Contains(s, quoted) {
		t.Errorf("RED: want ERROR with the status and without the text:\n%s", s)
	}
}

type quotedError struct{ text string }

func (e *quotedError) Error() string { return "not for " + e.text }
