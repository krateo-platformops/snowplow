//go:build js && wasm

package fakeapiserver

// readset.go — #1759: the `snowplow.read` event lines.
//
// The js main registers ObserveRead as snowplow's read-set observer
// (dispatchers.SetReadSetObserver). For every top-level customer /call it is handed the dependency
// coordinates the call's resolve recorded, at any response status, with the call's own target and
// status. The fake writes ONE flat line per coordinate into its request line stream, so the sandbox
// capture learns which reads snowplow answered from its informer without an apiserver GET (#1668).

// ReadEdge is one dependency coordinate a call read, spelt as the fake's request lines spell one:
// Group "" for the core group, the plural Resource, Namespace "" for a cluster-scoped read, and
// Name "*" for a list read.
type ReadEdge struct {
	Group, Version, Resource, Namespace, Name string
}

// ReadCall is the call a read set belongs to: the RESTAction or widget the customer called and the
// HTTP status it was answered with.
type ReadCall struct {
	Group, Resource, Namespace, Name string
	Status                           int
}

// readEventKeys is the line's closed key set, in the order of the contract. A change here is a
// change of the line contract the sandbox capture reads.
var readEventKeys = []string{"event", "group", "version", "resource", "namespace", "name",
	"callGroup", "callResource", "callNamespace", "callName", "callStatus"}

// ObserveRead is the sandbox's read-set observer. It logs one `snowplow.read` line per edge:
//
//	{"event":"snowplow.read","group","version","resource","namespace","name",
//	 "callGroup","callResource","callNamespace","callName","callStatus"}
//
// every value a string but callStatus, a number. No body, path, message or identity: the observer is
// handed coordinates only. It touches no store state, so it takes no lock.
func (s *Server) ObserveRead(call ReadCall, edges []ReadEdge) {
	for _, e := range edges {
		s.o.Log(readLine(call, e))
	}
}

func readLine(call ReadCall, e ReadEdge) map[string]any {
	return map[string]any{
		"event": "snowplow.read",
		"group": e.Group, "version": e.Version, "resource": e.Resource, "namespace": e.Namespace, "name": e.Name,
		"callGroup": call.Group, "callResource": call.Resource, "callNamespace": call.Namespace, "callName": call.Name,
		"callStatus": call.Status,
	}
}
