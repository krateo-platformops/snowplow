## 2026-12-31: while a first page is prepared, a RESTAction is computed once for its person (#1646)

The parts of a first page read the same few RESTActions, and each part computed its own. Now the first part that needs an answer computes it, and the others of the same person wait for it or take it: the first-login lane's parts, and the person's own requests for widgets while the lane works on them. It ends with the lane's work on that person, and at once with a sign-out.

- Never passed on: another person's answer, data of a third party, anything read with the person's own token or from a Secret, a RESTAction that writes, an answer that shows who asks, one that depends on the widget that asks (a RESTAction that leads back to it), a failed or uncertain one, and one that is built from something that has changed since, rights included.
- The room that the lane reserves for a sign-in now includes these answers.
- A request that asks for a fresh answer, an export, a dry run, `POST /call/read` and a call with a delegated token compute for themselves, as before.
- When memory is short, a person's request doesn't wait for a part of the lane that queues for it: one request computes in its place, and the others wait for that one.
- A session Secret that is written again without a new sign-in (a label, somebody else's annotation) no longer counts as one: the lane's work on the person goes on.
- New stats in `snowplow_first_login_lane`: `shared_computed_total`, `shared_taken_over_total`, `shared_waited_total` with `shared_wait_ms_total`, and `shared_refused_*_total`, one for each reason.

Details: `docs/first-login-lane-1646.md`.
