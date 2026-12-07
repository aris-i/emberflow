# Plan: adopt the VSync plan, implement, grade workflow

Branch: `claude/project-thread-y7umm0` off `master`. Implementer: Claude.

## Goal

Bring the working process used in the VSync repository (`aris-i/vsync`, branch
`m1-integration`) to Emberflow: plans in the repository, a draft PR that holds the
plan first, a 0 to 100 grade with one adjustment retry, a standard PR body with a
local checks note, and a PR check that skips drafts and runs when a PR is ready.

## Out of scope

VSync-only parts (post-merge status issue, merge hold, Android / NDK checks,
counted-lines report). No library code, version bump or publish.

## Steps

1. `.junie/WORKFLOW.md` (same loop as baisic-topics), `.junie/plans/README.md`, this plan.
2. `.junie/AGENTS.md`: read `README.md` first, keep the public API compatible, follow
   the workflow, update the README and say when a publish is needed.
3. `.github/pull_request_template.md` with a Version and API section and the local
   checks note for `npm run check` and `npm run build`.
4. `.github/workflows/check.yml`: `npm ci`, `npm run check`, `npm run build` on PRs into
   `master` and `version-*`; drafts skipped; actions pinned to commit SHAs.

## Tests

`npm ci`, `npm run check` and `npm run build` pass locally on the base.

## Versioning and gating

None.
