#!/usr/bin/env bash
# check_js_wasm.sh: the browser build (GOOS=js GOARCH=wasm, the Agentiko sandbox) gate.
#
#   1. the whole program compiles for js/wasm;
#   2. go vet passes for js/wasm on the packages that carry browser-only code;
#   3. the browser bridge's and the sandbox fake apiserver's tests run for js/wasm under Go's
#      own wasm runner (Node.js), and Phase 1's frontend ConfigMap read against the fake;
#   4. the egress tests run under both of net/http's js/wasm modes, the fetch-mode
#      ones against a real Node HTTP server through Node's real fetch;
#   5. the fake apiserver's field selectors equal kube-apiserver's, labels and value paths
#      (scripts/checkfieldlabels);
#   6. gosec, run as the browser build (GOOS=js GOARCH=wasm), finds nothing in the packages
#      whose browser build compiles other files than their server build;
#   7. the server build contains none of the browser code (main_browser_build_test.go:
#      no internal/browserbridge, no internal/sandbox/..., no syscall/js, credhttp.BrowserEgress nil,
#      credhttp's guardedTransport dialguard's own).
#
# Run from go/snowplow. Needs node on PATH for steps 3 and 4.
#
# Every Node run below goes through one launcher (WASM_NODE) that
# is Go's own go_js_wasm_exec with one more V8 flag, --no-maglev. Why (#1627): a wasm test binary
# intermittently stopped at its first instruction, with Node idle at 0% CPU and Go's own -timeout never
# firing (the go command's kill at timeout+1m, "signal: quit", was the only end of it). A native stack
# sample of the stuck node showed V8 itself deadlocked: the main thread drained the platform's tasks
# while a Maglev compile job, building its deoptimisation data on a background thread, waited for a
# garbage collection that waited for it. No Go code is in that state, so no test timeout can name it
# and no retry makes the gate mean anything; Maglev is the tier that deadlocks, so it is off, and the
# runs go on in V8's other tiers (the wasm runs are the sandbox's tests, not a benchmark).
# The -timeout values stay what they were: a bound on a test that really stalls, a defect.
set -euo pipefail

cd "$(dirname "$0")/.."

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
WASM_DIR="$(go env GOROOT)/lib/wasm"
RUNNER="$WASM_DIR/wasm_exec_node.js"
NODE_FLAGS=(--stack-size=8192 --no-maglev)
# go_js_wasm_exec, with NODE_FLAGS (the go command's -exec takes one program, not a flag list)
WASM_NODE="$TMP/go_js_wasm_exec"
printf '#!/usr/bin/env bash\nexec node %s "%s" "$@"\n' "${NODE_FLAGS[*]}" "$RUNNER" >"$WASM_NODE"
chmod +x "$WASM_NODE"

# wasm_test runs the js/wasm `go test`, its whole output on the screen as it comes, and on a failure
# says so with the command, so the output above is the failing test's in full (#1627: nobody had captured
# one). A run the go command had to kill ("signal: quit") that never printed Go's own "panic: test timed
# out" is not a test that was slow: the program stopped under Go's runtime, which is named here.
wasm_test() {
  local rc=0
  GOOS=js GOARCH=wasm go test "$@" 2>&1 | tee "$TMP/gotest.out" || rc="${PIPESTATUS[0]}"
  if [ "$rc" -ne 0 ]; then
    echo "check_js_wasm: FAIL: go test $* (js/wasm); its whole output is above" >&2
    if grep -q 'signal: quit' "$TMP/gotest.out" && ! grep -q 'panic: test timed out' "$TMP/gotest.out"; then
      echo "check_js_wasm: the test binary was killed without Go's own timeout ever firing: node stopped under it (see #1627), not a test result" >&2
    fi
  fi
  return "$rc"
}

echo "== js/wasm: build"
GOOS=js GOARCH=wasm go build -o /dev/null .

echo "== js/wasm: vet"
GOOS=js GOARCH=wasm go vet . ./internal/browserbridge ./internal/sandbox/... ./internal/credhttp ./internal/testsupport/jsfetch

echo "== js/wasm: bridge and fake apiserver tests under Node"
command -v node >/dev/null || { echo "node is required to run the js/wasm tests" >&2; exit 1; }
wasm_test -count=1 -timeout 120s \
  -exec "$WASM_NODE" ./internal/browserbridge ./internal/sandbox/...
# Phase 1's own frontend-ConfigMap reader against the fake apiserver (the ConfigMap the fake synthesises,
# fakeapiserver §8), and Phase 1 completing with the root INIT names while authn is unavailable, as in the sandbox
# (#1530): the dispatchers tests that run in the browser build
echo "== js/wasm: Phase 1's frontend ConfigMap read and roots against the fake apiserver"
wasm_test -count=1 -timeout 120s -v \
  -run '^(TestPhase1ReadsINITFromTheFakeEnvsFrontendConfigMap|TestPhase1CompletesWithTheRootFromINITAgainstTheFakeWithAuthnUnavailable)$' \
  -exec "$WASM_NODE" ./internal/handlers/dispatchers

# The egress tests under both of net/http's js/wasm modes: plain `node` (argv0
# "node": Go's in-process network, where BrowserEgress must
# be the identity) and a renamed argv0 (net/http uses Node's fetch, as a
# browser's). In fetch mode no TestBrowserFetch_ test may skip: a skip there
# means the mode was not the one this script meant, and nothing was checked.
EGRESS_TESTS='^TestBrowser(Egress|Fetch)_'

run_node() { # mode binary
  SNOWPLOW_JS_MODE=node node "${NODE_FLAGS[@]}" "$RUNNER" "$2" -test.run "$EGRESS_TESTS" -test.v -test.count=1 -test.timeout=120s >"$TMP/out" 2>&1 || { cat "$TMP/out"; return 1; }
  grep -E '^(--- |ok|PASS|FAIL)' "$TMP/out"
}
run_fetch() { # binary
  SNOWPLOW_JS_MODE=fetch bash -c 'exec -a snowplow-js-fetch node "$@"' _ "${NODE_FLAGS[@]}" "$RUNNER" "$1" -test.run "$EGRESS_TESTS" -test.v -test.count=1 -test.timeout=120s >"$TMP/out" 2>&1 || { cat "$TMP/out"; return 1; }
  grep -E '^(--- |ok|PASS|FAIL)' "$TMP/out"
  if grep -E '^--- SKIP: TestBrowserFetch_' "$TMP/out"; then
    echo "a fetch-mode test skipped in fetch mode" >&2
    return 1
  fi
  grep -qE '^--- PASS: TestBrowserFetch_' "$TMP/out" || { echo "no fetch-mode test ran" >&2; return 1; }
}

for pkg in ./internal/credhttp ./internal/resolvers/restactions/api; do
  echo "== js/wasm: browser egress under both net/http modes: $pkg"
  GOOS=js GOARCH=wasm go test -c -o "$TMP/pkg.test" "$pkg"
  run_node node "$TMP/pkg.test"
  run_fetch "$TMP/pkg.test"
done

# The fake apiserver's field selectors (fieldlabels.json) against kube-apiserver's own source for
# the version the table names: every v1 AddFieldLabelConversionFunc, read with go/ast.
echo "== fake apiserver: field selectors equal kube-apiserver's"
K8S_VERSION="$(sed -n 's/^[[:space:]]*"upstream": "k8s.io\/kubernetes \(v[0-9.]*\)",$/\1/p' internal/sandbox/fakeapiserver/fieldlabels.json)"
[ -n "$K8S_VERSION" ] || { echo "fieldlabels.json names no upstream version" >&2; exit 1; }
K8S_DIR="$(go mod download -json "k8s.io/kubernetes@$K8S_VERSION" | sed -n 's/^[[:space:]]*"Dir": "\(.*\)",$/\1/p')"
[ -d "$K8S_DIR" ] || { echo "could not download k8s.io/kubernetes@$K8S_VERSION" >&2; exit 1; }
go run ./scripts/checkfieldlabels "$K8S_DIR" internal/sandbox/fakeapiserver/fieldlabels.json

# gosec over the browser build: the org's security workflow runs gosec with the default GOOS, so it
# never sees a file only the browser build compiles. This runs it with GOOS=js GOARCH=wasm over every
# package whose browser build compiles other files than its server build, and fails on any finding.
# The scope is the go command's own file selection, so every way a file reaches the browser build
# counts: a *_js.go or *_wasm.go name with no build line, a //go:build line naming js or wasm, a
# negated one (!unix, !linux) the browser satisfies. A package that compiles the same files for both
# is the server build's code, which the org workflow scans; third-party dependencies are not in scope.
# The tool is pinned by version and its module checksum is checked against the one recorded here
# (sum.golang.org's, also verified by the go command through GOSUMDB).
GOSEC_VERSION=v2.30.0
GOSEC_SUM="h1:67aF6LHa7SAL6QEc4es857GrXTT50gUqmrl0XPhtDx0="
echo "== js/wasm: gosec $GOSEC_VERSION"
sum="$(go mod download -json "github.com/securego/gosec/v2@$GOSEC_VERSION" | sed -n 's/^[[:space:]]*"Sum": "\(.*\)",$/\1/p')"
[ "$sum" = "$GOSEC_SUM" ] || { echo "gosec $GOSEC_VERSION module checksum is $sum, want $GOSEC_SUM" >&2; exit 1; }
GOBIN="$TMP/bin" go install "github.com/securego/gosec/v2/cmd/gosec@$GOSEC_VERSION"
MODDIR="$(go list -m -f '{{.Dir}}')"
pkg_files() { # GOOS GOARCH: one line per package, its directory (relative) and the files it compiles
  GOOS="$1" GOARCH="$2" go list -e -f '{{.Dir}} {{.GoFiles}}' ./... | sed "s|^$MODDIR|.|" | LC_ALL=C sort
}
pkg_files js wasm >"$TMP/files.js"
pkg_files linux amd64 >"$TMP/files.linux"
LC_ALL=C comm -23 "$TMP/files.js" "$TMP/files.linux" >"$TMP/files.browser"
[ -s "$TMP/files.browser" ] || { echo "no package compiles other files for js/wasm than for linux/amd64: the gosec scope is empty" >&2; exit 1; }
echo "gosec scope: the packages whose js/wasm files differ from their linux/amd64 ones (js/wasm files shown):"
sed 's/^/  /' "$TMP/files.browser"
JS_PKGS="$(cut -d' ' -f1 "$TMP/files.browser")"
# shellcheck disable=SC2086
GOOS=js GOARCH=wasm "$TMP/bin/gosec" -fmt text $JS_PKGS

echo "== server build: contains none of the browser code"
go test -count=1 -run 'TestBrowserBuild_' . ./internal/credhttp

echo "check_js_wasm: OK"
