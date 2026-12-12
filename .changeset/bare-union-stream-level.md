---
"llama-index-workflows": patch
---
Keep a bare union member of a `list[A] | B` step at the enclosing stream level, so a nested fan-out with a fast path no longer fires its outer join early with an empty list.
