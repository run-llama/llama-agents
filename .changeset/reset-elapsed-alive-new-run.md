---
"llama-index-workflows": patch
---

Reset `elapsed_alive` across the broker tree when starting a new run on a reused completed `Context` or snapshot, while preserving spent alive time when resuming an unfinished run.
