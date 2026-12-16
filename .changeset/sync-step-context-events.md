---
"llama-index-workflows": patch
---

Allow synchronous workflow steps and worker threads to call `ctx.send_event` and `ctx.write_event_to_stream` without raising `RuntimeError: no running event loop`.
