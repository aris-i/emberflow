# Plan: prune RTDB `forms/` by their own age, separate from `@actions` cleanup

Branch: `claude/project-thread-kelhzb` off `master`.

## Problem

Today the only thing that deletes `forms/{uid}/{formId}` in the Realtime Database is the
`@actions` entry in `getInternalCleanupConfigs()` (`src/utils/cleanup.ts`): when an
`@actions` doc older than 7 days is deleted, its `onBatchDeleted` hook nulls the matching
form. A form that never produced an `@actions` doc is never deleted. That covers:

- forms rejected before the action is written: `validation-error`, `security-error`,
  `cancelled`, the early `error` exits (bad app version, bad doc path, ...);
- forms stuck in `submit` or `processing` (function crash, timeout, bill-protect);
- forms whose `@actions` doc was deleted before the July `.select()` fix in
  `deleteCollection`, where `eventContext` was not read and the form was left behind.

In production this left about 654k forms older than 7 days across 272 users. A one-off
manual prune handles that backlog; this PR stops it from growing again.

## Design

### Age source: the push ID

Every client writes forms with `push()` (`emberflow-web-client`, `emberflow-rn-client`,
`emberflow-admin-client`), so each form key is a Firebase push ID whose first 8 characters
encode the creation time in milliseconds, in an alphabet that sorts in time order.
`submittedAt` is not usable: the admin client writes a Firestore `Timestamp` object while
the other clients write an RTDB server timestamp number.

Using the key means:

- `orderByKey().endAt(<8-char prefix of the cutoff>)` returns only forms created before the
  cutoff. Keys are always indexed, so no `.indexOn` rule is needed.
- Forms are pruned by their own age, whatever their status and whether or not an
  `@actions` doc exists.
- A key that is not a 20-character push ID, or decodes to a time at or after the cutoff,
  is never deleted. It is counted and logged as `skipped`.

### Listing users without downloading forms

`ref("forms").get()` would download every form. The Admin SDK has no shallow read, so
the function calls the RTDB REST API once per run, `GET <dbUrl>/forms.json?shallow=true`,
with the Admin app's credential access token. That returns only the uid keys.

### Deleting

Per uid, page with `orderByKey().endAt(cutoffKey).limitToFirst(500)` (and `startAfter` the
last key so skipped keys can't loop), then one multi-path `update({key: null, ...})` on
`forms/{uid}` per page. Users are processed with `runWithConcurrency` (default 4). Each run
starts from a random point in the uid list so a time-boxed run can't starve the users at
the end of the list.

The run stops early, between pages, when it passes a time budget (default 420 s of the
540 s timeout) or a delete cap (default 200,000 per run). The next run continues.

### New scheduled function

A separate `cleanupForms` scheduled function (hourly at minute 30), rather than another
step in `cleanupCollections`, so an RTDB failure or a long backlog can't use up the
Firestore cleanup's timeout, and the other way round. Its schedule, memory and timeout can
be overridden through `projectConfig.functionsConfig.cleanupForms`.

### Config

New optional `projectConfig.formsCleanup`:

```ts
formsCleanup?: {
  disabled?: boolean;            // default false
  olderThan?: {value: number; unit: CleanupTimeUnit}; // default 7 days
  maxDeletesPerRun?: number;     // default 200_000
  timeBudgetSeconds?: number;    // default 420
  userConcurrency?: number;      // default 4
};
```

### Decoupling `@actions`

Remove the `onBatchDeleted` hook from the built-in `@actions` config. `@actions` docs keep
their 7-day retention and are deleted exactly as before. Forms are now deleted only by
`cleanupForms`. The `onBatchDeleted` option stays on `CleanupConfig` for project configs.

## Files

- `src/utils/forms-cleanup.ts` (new): push-ID helpers, `listFormUserIds`,
  `pruneUserForms`, `cleanupForms`.
- `src/utils/cleanup.ts`: drop the `@actions` RTDB hook.
- `src/index.ts`: register `cleanupForms`.
- `src/types.ts`: `FormsCleanupConfig`, `ProjectConfig.formsCleanup`,
  `functionsConfig.cleanupForms`.
- `README.md`: document the new function and the change to `@actions`.
- Tests: `src/tests/utils/forms-cleanup.test.ts` (new), update `cleanup.test.ts`.

## Out of scope

- The one-off prune of the existing backlog (done manually, separately).
- emberflow CI (unchanged).
- Publishing to npm and bumping emberflow in baisic-topics `functions/` (after review).

## Version

Minor bump, 2.4.0 to 2.5.0: a new deployed function and a new optional config; no
breaking API change. Behaviour change: forms are now deleted by age even when no
`@actions` doc exists.

## Rollout notes

- Run the manual backlog prune first, or the first runs spend their budget on old forms
  (that is safe, just slow: up to 200k per hour).
- After deploy, check the logs for `cleanupForms: deleted N forms (skipped M) across U users`.

## Tests

- push-ID encode and decode round trip; `cutoffKey` sorts before keys created after it and
  after keys created before it.
- `pruneUserForms` deletes only push-ID keys older than the cutoff, pages with
  `startAfter`, stops at the cap and the deadline.
- `cleanupForms` reads the shallow uid list, skips when `disabled`, uses defaults, and
  isolates per-user failures.
- `@actions` built-in config no longer has `onBatchDeleted`; `cleanupCollections` makes
  no RTDB writes.

## Emulator QA (21 Dec 2026)

`qa/forms-cleanup-emulator.js` runs `cleanupForms` and `cleanupCollections` against the
RTDB and Firestore emulators (demo project only). Build first, then from the repo root:

```
npx firebase-tools emulators:exec --config qa/firebase.json \
  --only database,firestore --project demo-emberflow "node qa/forms-cleanup-emulator.js"
```

(firebase-tools 15 needs Java 25; with an older JDK use `firebase-tools@14`.)

The first run found a bug: under the emulator `rtdb.ref().toString()` drops the
namespace, so the shallow REST read hit the wrong namespace and listed no users. Fixed by
building the emulator URL with `?ns=` from the app's `databaseURL` (`emulatorNamespace()`).
Production URLs are unaffected (the host names the database there).
