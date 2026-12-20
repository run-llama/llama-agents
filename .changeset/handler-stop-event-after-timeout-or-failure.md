---
"llama-index-workflows": patch
---
WorkflowHandler.get_stop_event() now returns the WorkflowTimedOutEvent or WorkflowFailedEvent after a run times out or a step fails, instead of None.
