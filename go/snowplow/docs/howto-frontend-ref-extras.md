# Frontend integration: a resourcesRefs item carries its own extras (#1792)

This guide is for a frontend session. It describes a new field on a widget's
`status.resourcesRefs.items[]` entry, and what the SPA does with it. It comes
from the handler and resolver code:

- `apis/templates/v1/resourcesrefs.go` (`ResourceRef.extras`,
  `ResourceRefResult.extras`);
- `internal/resolvers/widgets/resourcesrefstemplate/resolve.go`
  (`createResourceRef`);
- `internal/resolvers/widgets/resourcesrefs/resolve.go` and `failed.go`;
- `internal/handlers/dispatchers/widgets_inline.go` (`mergeRefExtras`).

## 1. What it is

A page often needs one child widget per item: the same widget repeated, each
showing its own slice of data (one tile and one chart per currency). Before
this change an iterator could vary only the child's `id`, `apiVersion`,
`name`, `namespace` and `resource`, so every repeated child answered the same
`/call`.

A ref can now also carry `extras`, a map from key to value:

- In `spec.resourcesRefsTemplate[].template.extras` each value is a jq template,
  evaluated once per iterator item, like `name` and `namespace`.
- In `spec.resourcesRefs.items[].extras` the values are literal.

The resolved item carries the evaluated values next to `path`:

```json
{
  "id": "tile-eur", "verb": "GET", "allowed": true,
  "path": "/call?resource=panels&apiVersion=...&namespace=ns&name=currency-tile",
  "extras": { "currency": "EUR" }
}
```

An item without extras has no `extras` key, as before.

## 2. What the SPA does

`extras` is **not** in `path`. Request the child at that `path` with
`?extras=<JSON of the item's extras>`, the same way the SPA sends any extras.

The item's extras win over the extras the page itself sends (route, query,
drawer) on a shared key.

**They belong to that one read.** The child's own children are not sent them.
Snowplow warms the cells on that rule. A widget that wants a value further down
passes it on in its own refs, for example
`extras: { currency: "${ .currency }" }` in its `resourcesRefsTemplate`.

An **inline** child is resolved by the server, with the request extras its parent
declares in `spec.keyExtras` and the item's own over them. So an inline child of a
widget that was itself read with item extras sees those too, when the parent
declares them. A child the SPA reads does not.

The `/refreshes` coordinates must carry the same `extras` the read carried,
because the refresh key is built from the coordinates the client sends.

## 3. What the child must declare

A child **widget** must list each key in `spec.keyExtras`. Then each value is its
own cell and each is warmed at boot. A widget never sees a key it does not
declare (#1793): every value then gets the same answer, from one cell.

A child **RESTAction** declares nothing: it is resolved with every extra the
request carries, and each distinct set of extras is its own cell. Those cells are
filled by the first request, not warmed at boot (#1800).

## 3a. Every widget CRD must declare `extras`

The apiserver prunes any field a CRD schema does not declare, so the field has to
be in the schema of every widget kind, in both places a ref is written:

- `spec.resourcesRefs.items[]`
- `spec.resourcesRefsTemplate[].template`

with this shape:

```yaml
extras:
  type: object
  additionalProperties:
    type: string
```

Without it, an `extras` written on an item is dropped when the widget is stored,
and snowplow never sees it: the child is read without the extras and every item
shows the same cell. The widget CRD generator must emit it for every kind.

Snowplow also keeps the set of cells it warms in step with the data. When a parent
is walked in full and no longer lists a value (a currency removed from a list),
the cell for that value stops being warmed. A walk that failed or stopped early
removes nothing.

## 3b. What is not warmed

These are read cold the first time. The answer is correct and is cached then.

- **A widget inside itself.** Warming does not go into a widget that is already on
  the path from the page's root, whatever its extras. The second level of a tree
  built from one repeated widget, and a link that opens the enclosing widget with
  another value (a "next month" button), are filled by the first request.
- **A value computed from the viewer's identity** (`${ .username }` in a widget that
  declares `identityContext`). Let the child declare `identityContext` instead: its
  cell is then warmed for each viewer.
- **A child RESTAction** reached with extras (#1800).

## 4. When the item is refused

An item whose `extras` name `slice` or a viewer-context key (`username`,
`groups`, `displayName`, `tz`) is a failure entry in the same form as a
reference that cannot be resolved (#1564): `allowed:false`, no `path`, and
`error` set to a 400 whose `message` names the keys (never a value). The other
items resolve as usual.

A key that collides with a stage name of the child's RESTAction cannot be seen
from the parent. The child answers 400, as it does for any request (#1116).
