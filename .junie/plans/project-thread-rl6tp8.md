# Plan: removing a value must never create an empty record

Branch: `claude/project-thread-rl6tp8` off `master`.

## Goal
Baisic has empty dining area and printer records. Its own fix is baisic-topics PR 1158. Three gaps can only be closed here:

1. Removing a value from a document that is already gone creates that document again, empty. The write is `set` with `merge: true`.
2. When a map view (`doc#prop`) is deleted and its source isn't known, the link clean-up uses the destination's ID as the source's ID, and so writes to the wrong document.
3. When a printer moves from area A to area B, area A keeps an old link to it. Deleting A then wipes B from the printer.

## Out of scope
- No change to stored data. Existing empty records and old links stay until something deletes or updates them.
- `create` and `merge` with real values still create a missing document, as before.
- Instructions that add or count (`++`, `--`, `arr(+x)`) still create it too.
- No npm publish, no deploy, no version bump in baisic-topics.

## Steps
1. **Removals** (`src/utils/batch.ts`, `src/index-utils.ts`): remove fields with `update`, and ignore "not found". One missing document would fail a whole batch, so removals run after the batch, one update per document. In a transaction, check that the document exists first.
2. **Removal-only instructions** (`src/utils/distribution.ts`, `src/index-utils.ts`): skip `del` and `arr(-x)` when the document is missing.
3. **Know the source** (`src/logics/view-logics.ts`): read what a delete is about to remove before writing, not after. If the source is still unknown for a map view, log a warning and skip.
4. **Moved values** (`src/logics/view-logics.ts`): when a source is deleted, compare its ID with the one each map view holds now. If they differ, delete only the old link.
5. README, and version 2.5.2.

## Tests
- Unit tests for each step, including missing documents, other errors, transactions and merged messages.
- Baisic's real dining area, table, device and printer code in the Firestore emulator with this build. Run with and without PR 1158.

## Costs
- One extra read for each delete that has view logics and carries no `doc`.
- When a source is deleted, one extra read for each document that shows it as a map view.
- Removals are no longer in the same batch as the other writes. If one fails, the others are already saved. The error still surfaces.

## Local checks
`npm run check` and `npm run build`.

## Versioning and gating
Patch release 2.5.2, no API change. To take effect it needs an npm publish, a bump in baisic-topics `functions/`, and a Functions deploy. All three wait for Aris.
