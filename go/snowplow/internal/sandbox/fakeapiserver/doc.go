//go:build js && wasm

// Package fakeapiserver is the Agentiko sandbox's Kubernetes apiserver: it serves a staged snapshot
// (agentiko-sandbox snowplow-wasm/SNAPSHOT.md) from memory, inside the browser build of snowplow.
// It exists only in the js/wasm build; a server build compiles none of it
// (main_browser_build_test.go), and no product code knows it exists: the js main wires it.
//
// It behaves as kube-apiserver v1.36 does wherever snowplow or client-go can observe it, using the
// libraries the apiserver itself uses where it can:
//
//   - request bodies are decoded with client-go's scheme (k8s.io/client-go/kubernetes/scheme), so
//     a protobuf body from a typed clientset is read as the apiserver reads it, and a built-in
//     object is round-tripped through its typed form (quantities are canonical, as the apiserver
//     stores them). A protobuf body of a kind the scheme does not register is the apiserver's 415.
//     Responses are JSON, which every client's Accept allows;
//   - merge and JSON patches go through gopkg.in/evanphx/json-patch.v4 with the apiserver's error
//     mapping (k8s.io/apiserver pkg/endpoints/handlers/patch.go);
//   - errors are k8s.io/apimachinery/pkg/api/errors Status values, so messages, reasons and details
//     are the apiserver's own;
//   - the watch cache is sized as k8s.io/apiserver's cacher sizes it (watchcache.go), so a watch
//     from a resourceVersion that left the window gets the same 410 Expired (the request line says
//     200, as the apiserver answers, and a `fake.watchExpired` event line names the watch).
//
// WHAT IT DOES NOT DO, each answered loudly (a `fake.unimplemented` request-log line and a 500),
// never leniently: strategic merge patch, server-side apply with a fieldManager, deletecollection,
// impersonation of extra fields, and version conversion. Defaulting of built-in kinds is not
// applied: the defaulters live in k8s.io/kubernetes, which no library exports; objects come from a
// cluster that already defaulted them.
//
// Authorization comes before routing, as in the apiserver's handler chain, and is RBAC alone over the
// snapshot's roles and bindings. A rules review lists RBAC's rules and is complete or not as the
// reference cluster answered it (snapshot.json capturedFrom.selfSubjectRulesReview): on a GKE cluster,
// whose IAM webhook authorizer follows RBAC, it is incomplete with the webhook's message.
//
// TWO OBJECTS ARE SYNTHESISED, not served from the snapshot (SNAPSHOT.md §8), each because a
// cluster's copy would carry what the sandbox must not hold, and each from what the sandbox itself
// gives (bridge.js's host config), in the snapshot identity's authn namespace:
//
//   - the visitor's clientconfig Secret: a bearer-token credential under the visitor's own name,
//     its token the one bridge.js generated (Options.VisitorToken). A cluster's would hold a real
//     credential;
//   - the frontend ConfigMap Phase 1 reads its navigation roots from (dispatchers phase1_roots.go),
//     under Phase 1's own name (internal/frontendconfig ConfigMapName), its config.json exactly the
//     text bridge.js hands the SPA (Options.FrontendConfig). A cluster's would describe that
//     cluster's portal, not the sandbox's.
//
// A snapshot that holds either one is refused, naming its key: a synthesised object is never one a
// cluster supplied (one rule for both, not left to bridge.js's snapshot rules alone). Readers reach both through the snapshot's RBAC alone, as any other object.
//
// READ SETS (#1759). ObserveRead, which the js main registers as snowplow's read-set observer
// (dispatchers.SetReadSetObserver), writes one `snowplow.read` event line per dependency coordinate a
// top-level customer call read, at any response status: {event, group, version, resource, namespace,
// name, callGroup, callResource, callNamespace, callName, callStatus}, spelt as the request lines spell
// them (group "" for core, the plural resource, name "*" for a list edge). Coordinates, the call's
// target and its status only; no identity, body, path or message.
//
// SCRIPTED STATUS WRITES (snapshot.json scripted.applyStatus, SNAPSHOT.md §6) stand for a controller's
// reconcile. A rule's on.verb is create, patch, update or delete (the timer starts when that write
// commits) or served (#1735: the timer starts when snowplow first serves the object to a top-level
// customer call). A served rule is armed by ObserveServed, which the js main registers as snowplow's
// served-objects observer (dispatchers.SetServedObjectsObserver); the observer is handed object
// coordinates only, never an identity. The rule's on {group, resource, namespace, name?, match} is
// matched against the stored object as for a write; a rule arms once per object uid, the uid read at
// the serve, so a page served again re-arms nothing and a write is never made to an object that took
// the name of the one served. Arming logs one `applyStatus.served` event line (the rule's id, the object, its uid, afterMs and the instant the timer starts from, no
// identity), which capture proofs time from. Any other on.verb is refused at load.
//
// Every request is logged as one line (Options.Log) in SNAPSHOT.md §4's format; the js main sends
// the lines to the worker's console.
//
// The js main (bridge_js.go) starts it with Listen, from the config bridge.js defines (HostConfig),
// on Go's in-process loopback network, and registers it with browserbridge as the "apiserver"
// target. snowplow's requests to the in-cluster address leave through the browser's fetch, and
// bridge.js's network seam relays them there, as a Service routes a pod's.
package fakeapiserver
