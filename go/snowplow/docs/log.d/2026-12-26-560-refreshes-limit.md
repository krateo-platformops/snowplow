## 2026-12-26: a live-update subscription holds up to 512 KiB, and the answer says so (#560)

One `/refreshes` stream takes up to 512 widgets, but its size limit of 16 KiB was used up by about 45 to 90 of them. A page with more had to leave widgets out, and those never updated.

- The size limit is now 512 KiB: 512 entries of 1 KiB, which is the longest names that Kubernetes allows and room for the extras. The limit of 512 entries stays.
- Every answer to an accepted token says both limits, in `X-Snowplow-Refreshes-Max-Bytes` and `X-Snowplow-Refreshes-Max-Entries`. A page on another address can read them. An older snowplow sends neither.
- A subscription over a limit is answered with `413` instead of `400`. As before, it is refused as a whole and never shortened.

How a page uses it: `docs/howto-frontend-live-refresh-sse.md`, section 5.1.
