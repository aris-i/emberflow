# Agent guidelines

## Before you start
- Read `README.md` first: it describes every Emberflow feature and its public API.
- Emberflow is a published npm library used by baisic-topics (`functions/`). Keep the public API backward compatible unless the plan says otherwise.
- If anything about the task is unclear or missing, ask before assuming.

## How to work
- Follow the plan, implement, grade loop in `.junie/WORKFLOW.md`. Implement only what the plan (and its latest `## Adjustment` section) says; if the plan is wrong or unclear, stop and say so instead of improvising.
- Commit and push when the implementation is done, then fill in the PR's Local checks note for the exact head SHA you pushed.
- Give a simple answer and explanation.
- Self-rate every answer from 0–100. Keep improving until the rating is 95 or above.

## After changes
- Update `README.md` when a feature or option changes.
- Bump `version` in `package.json` (semver) when the change is released, and say whether it needs `npm publish` and a version bump in baisic-topics `functions/`.
