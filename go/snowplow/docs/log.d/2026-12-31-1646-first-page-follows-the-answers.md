## 2026-12-31: at a sign-in, only what the first page shows is prepared first (#1646)

The first-login lane starts at the frame and builds what the person's own answers name: a part is next when its ref is allowed and its id is in the answer's `widgetData`. It used to build the whole declared tree of the frame and the home page, parts that the page doesn't show included. The rest of the person's parts is prepared in the background, as before.

- Everybody who signs in is worked on at once. The bound on parts built at the same time is unchanged, and the slots go round among the people.
- A widget that the start-up walk couldn't resolve no longer ends a sign-in's preparation: the person's own answer says what comes next.
- On a full store, for people with new rights, the parts that the first page doesn't show are not prepared ahead: they are built when somebody asks for them.
- Metrics keep their names. `snowplow_first_login_lane_queue_depth` counts parts waiting for a slot (it was people waiting for a worker). `snowplow_first_login_lane_nav_boundary_unknown_total` counts sign-ins whose reservation misses what is below a widget that the walk couldn't resolve; they are no longer handed back for it.
- `snowplow_first_login_lane_running` can be larger than the number of processors.

Details: `docs/first-login-lane-1646.md`.
