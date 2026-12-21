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

Nested extras context: the item's extras win over the extras inherited from the
enclosing subtree on a shared key (inner over outer). This is the same
precedence the server uses for an inline child (`rendered`). The server starts
from the extras the PARENT declares in `spec.keyExtras` (it drops the others
before it resolves the parent, #1793), so `rendered` equals what the child's own
`/call?extras=` returns when the inherited extras the child reads are declared by
the parent too.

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

When snowplow warms a page, the extras a parent was read with, and declares, reach
its children: a child gets them with its own item's extras laid over them (the item
wins on a shared key), the same rule the frontend applies to a nested context.

## 4. When the item is refused

An item whose `extras` name `slice` or a viewer-context key (`username`,
`groups`, `displayName`, `tz`) is a failure entry in the same form as a
reference that cannot be resolved (#1564): `allowed:false`, no `path`, and
`error` set to a 400 whose `message` names the keys (never a value). The other
items resolve as usual.

A key that collides with a stage name of the child's RESTAction cannot be seen
from the parent. The child answers 400, as it does for any request (#1116).
