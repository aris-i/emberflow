# Plan, implement, grade (the VSync workflow)

Every change goes through this loop. Junie or Claude can be the implementer; the user says which.

1. **Plan.** Claude writes the implementation plan in `.junie/plans/<branch-slug>.md`
   (format below) on a new branch off the target branch (usually `master`).
2. **Draft PR.** Claude opens a **draft** PR with only the plan in it. The PR body
   follows `.github/pull_request_template.md` and links the plan. CI does not run on
   drafts.
3. **Implement.** The implementer (Junie or Claude) implements the plan on the same
   branch, runs the local checks, and commits and pushes.
4. **Grade.** Claude grades the pushed implementation from 0 to 100 against the plan:
   functional correctness, edge cases, architecture (`README.md` and `src/`),
   tests and code quality. The grade and the reasons go in a PR comment.
5. **Below 95: one retry.** Claude appends an `## Adjustment N (<date>): <title>`
   section to the same plan file that says exactly what to fix. The implementer
   implements the adjustment, commits and pushes, and Claude grades again.
6. **Still below 95: Claude takes over** and implements on the same branch until the
   grade is 95 or higher.
7. **Ready.** At 95 or higher, with the local checks note filled in for the head SHA,
   the PR moves from draft to ready for review (for merging). CI runs at that point.

## Plan file format

- File: `.junie/plans/<branch-slug>.md`, where the slug is the branch name without the
  `junie/`, `claude/`, `feat/` or `fix/` prefix.
- Start with `# Plan: <goal in plain words>` and the line
  `Branch: \`<branch>\` off \`<target>\`.`
- Sections: **Goal**, **Out of scope**, the numbered steps, **Tests** (what proves each
  step), **Local checks** to run, and **Versioning and gating** when a logic, entity
  or app version is touched.
- Decisions made after the first draft are never edited into the original text.
  Append `## Adjustment N (<date>): <title>` at the end, saying what changed and why
  (for example, "aris chose ..."). Earlier sections stay as written.
- Keep the plan in the PR: it is merged together with the code, so the decision trail
  stays in the repository.
