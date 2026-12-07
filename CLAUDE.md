# Crukx platform — engineering rules

Deadline: 2026-12-10 23:59 UAE (developer preview). Owner of all work: Shafwan.
Contract: `docs/contracts.md` (frozen; changes need a migration note there).

## Linear is the shared context

Project "Crukx Developer Preview — Dec 10" in workspace Shafwan Works (team key `SHA`).
Read the relevant issue before starting work; it is the source of truth for scope and status.

For every change, in any repo:

1. Work against an issue. Put its key in the commit message: `feat(sdk): ... (SHA-29)`.
2. After pushing, on each issue the commit touched:
   - attach the commit URL (`attachmentLinkURL`, title `<repo>@<short-sha> <subject>`),
   - add the `repo:<name>` label for every repo touched (create the label if new),
   - comment what changed, what was verified (real test output) and what remains.
3. Move status honestly: Done only when verified; In Review when written but unverified (e.g. CI not run).
4. End of each work session: post a project update (`projectUpdateCreate`) — done, blockers, next.

## Quality

- `pnpm lint && pnpm typecheck && pnpm test` pass before every commit.
- Tests prove behaviour with real execution (child processes for crash tests). Never fabricate telemetry or benchmarks.
- Never silently replay side effects; never report failed/interrupted work as successful.
