---
"llama-index-workflows": patch
---

Reset `elapsed_alive` when a completed `Context` starts a new run, so the new run gets the full timeout budget while resumed runs keep their spent alive time.
