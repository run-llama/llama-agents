---
"llama-index-workflows": patch
---

Fix multi-slot join validation for steps reachable only through a `@catch_error` handler: accepted `StepFailedEvent` subclasses now count as top-level producers in `_validate_multi_slot_levels`, mirroring the boundary-input handling already present in `_validate_event_connectivity` (run-llama/llama_index#23971).
