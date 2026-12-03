---
"llama-index-workflows": patch
---

Fix journal restore and replay when steps wait on events with requirements, and keep scheduling the idle check after live add-event ticks so an unmatched reply still emits `WorkflowIdleEvent`
