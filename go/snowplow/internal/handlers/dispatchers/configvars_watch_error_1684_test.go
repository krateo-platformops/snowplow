package dispatchers

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kfake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

// A config-vars informer that cannot list says so at ERROR, without the API
// server's text.
func TestConfigVarsWatch_AFailedWatchIsLogged(t *testing.T) {
	bootRaceTestMu.Lock()
	defer bootRaceTestMu.Unlock()
	resetBootRaceState()
	t.Cleanup(resetBootRaceState)
	t.Setenv(frontendConfigConfigMapEnv, bootRaceConfigMapName)
	const quoted = "zz-person-a"
	logs := captureDefaultSlogForTest(t, slog.LevelWarn)

	kc := kfake.NewSimpleClientset()
	refuse := apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "", errors.New("not for "+quoted))
	kc.PrependReactor("list", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, refuse })
	t.Cleanup(SetConfigVarsWatchClientForTest(kc))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartConfigVarsWatch(ctx, nil, bootRaceNamespace)

	var rec map[string]any
	for deadline := time.Now().Add(10 * time.Second); rec == nil; time.Sleep(10 * time.Millisecond) {
		if rec = findLogRecord(t, logs.String(), "prewarm.configvars.watch.error"); rec == nil && time.Now().After(deadline) {
			t.Fatalf("RED: the failed list is not logged:\n%s", logs.String())
		}
	}
	if e, _ := rec["err"].(map[string]any); rec["level"] != "ERROR" || e["status"] != float64(403) || e["reason"] != "Forbidden" {
		t.Errorf("RED: want ERROR with the status and the reason, got %v", rec)
	}
	if strings.Contains(logs.String(), quoted) {
		t.Errorf("RED: a line carries the API server's text:\n%s", logs.String())
	}
}
