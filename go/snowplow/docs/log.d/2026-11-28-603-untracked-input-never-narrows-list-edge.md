## 2026-11-28 — #603: a resolve that read an untracked input never narrows a list edge

The list-interest commit (shadow) narrowed an edge whenever its own stage was informer-served
and the JQ read set was provable, without looking at the RESTAction's other stages. A stage whose
input the dependency graph does not cover (an `endpointRef` call to an external or other-cluster
endpoint, a read served from the shared external fetch, a write, a bare discovery GET, a GVR
with no informer) makes the cell's output not a function of its tracked inputs, so "this event
cannot change the cell" is false for every edge of that resolve. Such a resolve now commits All
for every list edge, with the new closed `why=untracked_stage` on
`snowplow_deps_interest_verdict_total`.

"Tracked" is defined by coverage: a call is tracked iff it recorded a dependency edge on a GVR
whose informer is registered and the stage targets this cluster, whoever dialled it. A
fall-through GET of a watched GVR is therefore tracked (its own edge still widens as
`not_informer_served`). One decision per key: every resolve under an L1 key (a widget's apiRefs,
their RESTActions, nested resolves) and every edge that reaches it by replay (a memo hit, a slice
of the shared full-list cell) is collected in a scope installed where the key is established
(`cache.WithL1KeyContext`). Until the key's terminal accepted Put every edge is pending, which reads
as all; at the Put the scope decides them together, narrowing an edge only when nothing under the key
read an untracked input. A replayed edge's producer state is an input to that decision, never copied
through, and a key that never reaches a Put narrows nothing. A re-resolve of the key (a spec
edit, a refresher pass, a concurrent `/call`) resets a narrowed edge to pending when it records it;
only the last computation to start narrows it again, at its own Put. See the file doc of
`go/snowplow/internal/resolvers/restactions/api/narrow.go`.
