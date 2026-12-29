## 2026-12-28: an open page is told when its stored answer leaves the store

Snowplow removes an answer from its store when the answer is too old, or when it can no longer be refreshed. An open page that watches it now gets the same `refresh` event as when an answer leaves for lack of room. It asks again and is told of later changes as before.

- Most answers have no age limit. One whose last refresh failed, or whose changes cannot all be followed, does: past an hour it leaves when something reads it, and past a day also in the regular pass, without a read. No timer was added.
- It is the same event as for a change, and has no content. For a part that was sent with `key`, it carries that key, and after it the key that the stream follows the part under now.
- If the source fails when the page asks again, the page gets that error.
- A page that opens its stream while its answers are already too old gets one event per answer.
- When a page's key changes and the answer under the old key is removed as well, the page can get two events for that key. That is one more read at most.

For a page: `docs/howto-frontend-live-refresh-sse.md`, section 10.
