# X-Ray

Agentic memory and code-graph server (Go), web UI in `ui/` embedded in the binary.
Architecture and flags: `docs/agent-notes.md`; decisions: `docs/adr/`.

## Rules

- Before commit: `make fmt`, `make lint`, `make test`; `make ui-test` for UI changes.
- Conventional commits. Code, CHANGELOG.md and ADR/todo updates go in one commit.
- Never commit secrets.
- An ADR is Implemented only in the commit that does it: set status, commit and
  todo link in the ADR, the todo, and both `README.md` indexes, with test names.

## Memory: X-Ray

X-Ray (MCP) is the memory. Before answering or changing unread code, use `recall`
(past decisions), `search_graph` and `search_graph_docs` with `map: "xray"`.
After editing a file, call `update_code_graph`. Save lessons with `remember`,
not in this file. Without X-Ray, say so and read the files.
