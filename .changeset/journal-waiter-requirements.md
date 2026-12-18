---
"llama-index-workflows": patch
---

Keep the requirements of `ctx.wait_for_event` waiters when a run is restored from the journal, so a resumed run filters answers the same way a run restored from `ctx.to_dict()` does.
