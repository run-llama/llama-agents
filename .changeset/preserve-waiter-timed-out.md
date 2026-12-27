---
"llama-index-workflows": patch
---

Preserve `timed_out` on `SerializedWaiter` so timed-out `wait_for_event` waiters still raise `asyncio.TimeoutError` after `Context.to_dict()` / `Context.from_dict()`.
