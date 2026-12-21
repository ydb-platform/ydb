# Design documentation

Read [parsers/README.md](parsers/README.md) before changing structured JSON
projection parsing or its client delivery behavior. Update it in the same change
when modifying covered behavior or invariants, including column identity, shared
traversal/replay, conversion and error isolation, row selection/message completion,
ownership, memory accounting or the documented TODOs. This applies to changes in
`parsers/`, `filters/` and `format_handler.cpp`.

Keep the document a current high-level overview with useful TODOs. Do not add a
chronological change log, commit history or test-run history. Keep detailed
benchmark results in `bench/README.md`.
