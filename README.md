# Emberflow

Emberflow is a library for Firebase Functions that simplifies the process of setting up security, validation, and business logic. It provides a structured way to handle Firestore events and keep your data in sync across different collections.

## Features

- **Centralized Security**: Define security rules for your entities in one place.
- **Validation**: Ensure your data is valid before it's saved to Firestore.
- **Business Logics**: Define complex business rules that are automatically triggered by Firestore changes.
- **Hourly Business Logics**: Run scheduled business logic every hour to perform routine tasks and automatically distribute documents.
- **View Logics**: Easily create and maintain denormalized data (views) across your database.
- **Manual View Materialization**: Hand-create `@views` links with `createViewDoc` for back-fills, guaranteed consistent with your registered `ViewDefinition`s.
- **Patch Logics**: Handle versioning and data migrations seamlessly.
- **Group Patch Engine**: Run one-time back-fills or bulk patch-logics runs over an entire collection, with progress tracking.
- **Pluggable Cleanup**: Automatically purge stale documents on a schedule using declarative, config-driven cleanup rules.
- **Billing Protection**: Built-in budget monitoring to prevent unexpected costs.

## Usage

To use Emberflow in your Firebase Functions project, follow these steps:

### 1. Install Emberflow

Install Emberflow in your `functions` folder:

```sh
npm install emberflow
```

### 2. Initialize Emberflow

Import and initialize Emberflow in your Firebase Functions `index.ts` file. You'll need to provide your database structure, entities, security, validation, and logic configurations.

```typescript
import * as admin from "firebase-admin";
import { initializeEmberFlow } from "emberflow";
import { projectConfig } from "./project-config";
import { dbStructure, Entity } from "./db-structure";
import { securityConfigs } from "./security";
import { validatorConfigs } from "./validators";
import { logics } from "./business-logics";
import { hourlyLogicConfigs } from "./hourly-logics";
import { patchLogicConfigs } from "./patch-logics";
import { cleanupConfigs } from "./cleanup-configs";
import { backFillPatchConfigs } from "./one-time-patches";

admin.initializeApp();

const { functionsConfig } = initializeEmberFlow({
  projectConfig,
  admin,
  dbStructure,
  Entity,
  securityConfigs,
  validatorConfigs,
  logicConfigs: logics,
  hourlyLogicConfigs, // optional, see "Hourly Business Logics" below
  patchLogicConfigs,
  cleanupConfigs, // optional, see "Collection Cleanup" below
  backFillPatchConfigs, // optional, see "Group Patch Engine" below
});

// Export the generated functions
Object.entries(functionsConfig).forEach(([key, value]) => {
  exports[key] = value;
});
```

`initializeEmberFlow` takes a single options object (`InitializeEmberFlowOptions`). `projectConfig`, `admin`, `dbStructure`, `Entity`, `securityConfigs`, `validatorConfigs`, `logicConfigs`, and `patchLogicConfigs` are required; `hourlyLogicConfigs`, `cleanupConfigs`, `backFillPatchConfigs`, and `userRegisterFn` are optional.

## Configuration

Emberflow relies on several configuration objects to define how your project behaves.

### Project Configuration (`projectConfig`)

Defines project-level settings, Pub/Sub options, and function configurations.

| Option | Type | Default | Description |
|---|---|---|---|
| `projectId` | `string` | *(required)* | Firebase project ID. |
| `region` | `string` | *(required)* | Default GCP region for deployed Cloud Functions. |
| `rtdbName` | `string` | *(required)* | Realtime Database instance name. |
| `budgetAlertTopicName` | `string` | *(required)* | Pub/Sub topic name for billing budget alerts. |
| `maxCostLimitPerFunction` | `number` | *(required)* | Default cost limit per function. |
| `specialCostLimitPerFunction` | `{ [key: string]: number }` | *(required)* | Map of function-specific cost limits. |
| `viewLogicsPublishConcurrency` | `number` | `50` | Maximum concurrency for publishing view-logic messages (clamped between `1` and `500`; `1` publishes one doc at a time: chains for one document run back-to-back; order across documents is not guaranteed, as before). |
| `pubsubPublishOptions` | `{ viewLogics?: PublishOptions }` | `{ viewLogics: { batching: { maxMessages: 100, maxMilliseconds: 10, maxBytes: 1048576 } } }` | Custom Pub/Sub `PublishOptions` overrides for topics (e.g. `viewLogics`). Deep-merges `batching` options so partial overrides preserve default limits. |
| `logicResultDocuments` | `"all" \| "errors-only" \| "none"` | `"all"` | Controls saving of `documents` subcollections under `@actions/{actionId}/logicResults`: `"all"` saves all document copies; `"errors-only"` copies documents only for results with status `"error"` (or all results when action ends `processed-with-errors`); `"none"` skips copying documents. In all modes, summary documents record `documentsCount` and `dstPaths` (first 50). |
| `logicErrorFormStatus` | `"finished" \| "thrown-only" \| "all"` | `"finished"` | What a business-logic error does to the form status. `"finished"` keeps the pre-2.4.0 behaviour (the form ends `"finished"`; errors only reach `@actions`). `"thrown-only"` ends the form `"error"` when at least one logic **threw**. `"all"` ends the form `"error"` when any logic result has status `"error"`. See [Form status when a logic errors](#form-status-when-a-logic-errors). |
| `functionsConfig` | `Record<string, FunctionConfig>` | `{}` | Per-function resource and runtime overrides (memory, timeout, maxInstances, etc.). |

### Database Structure (`dbStructure`)

Defines the hierarchy of your Firestore collections and how data is denormalized using views.

```typescript
import { propView, view } from "emberflow/utils/db-structure";

export const dbStructure = {
  servers: {
    [Entity.Server]: {
      // Embedded map propView
      createdBy: propView("map", Entity.User, ["name", "email"]),
      // Embedded array-map propView
      followers: [propView("array-map", Entity.User, ["name", "email"])],
    },
  },
  users: {
    [Entity.User]: {
      feeds: {
        [Entity.Feed]: {
          createdBy: [propView("map", Entity.User, ["name", "email"])],
        },
      },
    },
  },
};
```

#### View Types & Denormalization
- **Document Views (`view`)**: Denormalizes an entire document into a destination collection or document.
- **Property Views (`propView`)**: Embeds denormalized source entity properties inside a destination document:
  - `"map"`: Embeds a single source document as a map (e.g., `createdBy: { @id: "user123", name: "Alice", email: "alice@example.com" }`).
  - `"array-map"`: Embeds multiple source documents as a map of maps (e.g., `followers: { userA: { @id: "userA", name: "Alice" }, userB: { @id: "userB", name: "Bob" } }`).

#### Automatic View Lifecycle & `@views` Cleanup
- **Link Registration**: When destination documents or embedded `propView` properties are created or updated, Emberflow automatically creates reverse tracking documents in the source entity's `@views` subcollection (e.g., `users/user123/@views/servers+server1+createdBy`).
- **Fan-Out Synchronization**: When a source document is updated, Emberflow reads its `@views` subcollection and propagates the selected `srcProps` to all destination documents.
- **Automatic Deletion Cleanup**: When a destination document containing embedded `propView`s (`map` or `array-map`) is deleted, Emberflow automatically runs reverse view logics to delete all corresponding `@views` records from the source documents. This prevents orphaned `@views` records from lingering in Firestore, minimizing storage overhead and avoiding wasteful read/write operations during future source updates.
- **Removals Never Create Documents**: Deleting a view property (`doc#prop` or `doc#prop[id]`), and instructions that only remove values (`del`, `arr(-x)`), do nothing when the document no longer exists.
- **Unknown Sources Are Skipped**: When a deleted `map` property has no `@id`, its source can't be known, so Emberflow logs a warning and leaves the `@views` record in place.
- **Reassigned `map` Properties Are Kept**: When a source document is deleted, a `map` property that already holds a different source keeps its value. Only the old `@views` record is removed.

### Security Configs (`securityConfigs`)

Defines access control rules for each entity.

```typescript
export const securityConfigs: SecurityConfig[] = [
  {
    entity: Entity.User,
    securityFn: async (txnGet, entity, docPath, doc, actionType, modifiedFields, user) => {
      if (actionType === "delete") return { status: "rejected", message: "Deletes not allowed" };
      return { status: "allowed" };
    },
    version: "1",
  },
];
```

### Validator Configs (`validatorConfigs`)

Ensures data consistency before any logic is executed.

```typescript
export const validatorConfigs: ValidatorConfig[] = [
  {
    entity: Entity.User,
    validatorFn: async (document) => {
      const result: ValidationResult = {};
      if (!document.name) result["name"] = ["Name is required"];
      return result;
    },
    version: "1",
  },
];
```

### Business Logics (`logics`)

Defines the side effects of data changes.

```typescript
export const logics: LogicConfig[] = [
  {
    name: "EchoLogic",
    actionTypes: ["create", "update"],
    modifiedFields: "all",
    entities: "all",
    logicFn: async (txnGet, action, sharedMap) => {
      // Your business logic here
      return {
        name: "EchoLogic",
        status: "finished",
        documents: [], // documents to create/update/delete
      };
    },
    version: "1",
  },
];
```

#### Form status when a logic errors

By default (`logicErrorFormStatus` unset or `"finished"`), a form whose business logics return or throw errors still
ends with `@status: "finished"` and no `@messages`; the errors are only recorded on the `@actions` document
(`status: "processed-with-errors"`) and its `logicResults`. This is unchanged since 1.4.11.

Projects can opt in to surfacing logic errors to the client:

| Value | Form ends `"error"` when… |
|---|---|
| `"finished"` *(default)* | never: today's behaviour. |
| `"thrown-only"` | at least one logic **threw** an exception (Emberflow marks those results with `thrown: true`; a `thrown` value a logic returns itself is ignored). Logics that deliberately *return* `status: "error"` (soft skips) still end `"finished"`. |
| `"all"` | any logic result has `status: "error"`, returned or thrown. |

Any other value (for example the typo `"thrown_only"`) logs one warning per value and falls back to `"finished"`.

When the option turns a form into `"error"`:

- `@messages` starts with the fixed prefix **`logic-error:`**, then a note that other changes from the same form may
  already be saved, then each failed logic's name and message. Each message is cut to 200 characters and each logic
  name to 100; at most 10 logics are listed, followed by `(+N more)`. Line breaks (CR/LF) in names and messages are
  replaced with spaces, so the message is a single line.
- **Partial success:** sibling logics still run and their documents are still committed and distributed. `"error"`
  here does not mean a rollback.
- The words `contention` and `aborted` are rewritten in this message (to `conflict` / `stopped`), so clients that
  auto-retry on those words never resubmit a logic-error form. The full exception text stays in the server log
  (`Error in logic "…"`) and in `@actions/{actionId}/logicResults`.
- "No matching logics found" still ends `"finished"` in every mode.
- No new form status is introduced, so `emberflow-rn-client` and `emberflow-admin-client` need no upgrade:
  `"error"` is already a final status for both.
- The `@actions` status, `logicResults`, the `logicResultDocuments` copying, metrics and the post-commit order
  (form status, then view logics, then submit-form docs, then patch logics) are unchanged.

> **Client retry warning:** a client that resubmits a form when `@messages` contains contention words must skip
> messages that begin with `logic-error:`. Earlier logics may already have saved their changes, so a resubmit could
> apply them twice.

#### Unexpected errors in `onFormSubmit` (all modes, including the default)

Since 2.4.0, an unexpected exception caught by `onFormSubmit` itself writes a readable string to `@messages`: the
error's message, or JSON for a non-`Error` object, never `[object Object]`. Before 2.4.0 the raw error object was
written: a plain `Error` was stored with no `@messages` at all, while a gRPC-style Firestore error was stored as an
object such as `{code: 10, details: "…"}`.

- **Before the business-logic transaction commits**, the text is written unchanged. Nothing was saved, so a client
  that auto-retries on contention words can safely resubmit.
- **After the transaction has committed** (for example when the non-transactional distribution fails), `contention`
  and `aborted` are rewritten to `conflict` / `stopped` (case-insensitive, the same rewrite as `logic-error:`
  messages), so the client cannot resubmit on top of saved changes. The full original text stays in the server log
  (`Error in onFormSubmit` and an `onFormSubmit failed after commit` warning).

### Hourly Business Logics (`hourlyLogicConfigs`)

Defines business rules that execute on a scheduled hourly basis under a single `hourlyBusinessLogics` Cloud Function (`0 * * * *`).

```typescript
import { HourlyLogicConfig, HourlyLogicFn } from "emberflow";
import * as admin from "firebase-admin";

const syncHourlyStatus: HourlyLogicFn = async (event) => {
  // Your hourly logic here
  return {
    name: "SyncHourlyStatus",
    status: "finished",
    documents: [
      {
        action: "merge",
        dstPath: "system/hourly-status",
        doc: {
          lastRunAt: admin.firestore.Timestamp.now(),
          scheduleTime: event.scheduleTime,
        },
      },
    ],
  };
};

export const hourlyLogicConfigs: HourlyLogicConfig[] = [
  {
    name: "SyncHourlyStatus",
    hourlyLogicFn: syncHourlyStatus,
  },
];
```

Pass `hourlyLogicConfigs` to `initializeEmberFlow`. Returned documents are automatically consolidated, distributed to Firestore, and cascade to matching view logics and patch logics. Function resources (region, memory, timeout) can be configured via `projectConfig.functionsConfig.hourlyBusinessLogics`.

### Patch Logics (`patchLogicConfigs`)

Patch logics handle data migrations and versioning. They are triggered when a document's `@dataVersion` is lower than the required version defined in the patch logic configurations.

#### 1. Define the `PatchLogicFn`
A patch logic function transforms existing document data to a new version.

```typescript
import { PatchLogicFn, LogicResult } from "emberflow/src/types";

const updateUserData: PatchLogicFn = async (dstPath, data) => {
  const { fullName } = data;
  const [firstName, lastName] = fullName.split(" ");

  return {
    name: "updateUserData",
    status: "finished",
    documents: [
      {
        action: "merge",
        dstPath: dstPath,
        doc: { firstName, lastName },
        instructions: { fullName: "del" },
      },
    ],
  };
};
```

#### 2. Configure the `PatchLogicConfig`
Register the patch logic for a specific entity and version.

```typescript
import { PatchLogicConfig } from "emberflow/src/types";

export const patchLogicConfigs: PatchLogicConfig[] = [
  {
    name: "updateUserData",
    entity: "User",
    patchLogicFn: updateUserData,
    version: "1.1.0", // The version this patch achieves
  },
];
```

#### 3. How it Works
- **Triggering**: There are two ways patch logics run:
    - **Automatic, per-document (default)**: You only register `patchLogicConfigs`. Emberflow
      automatically queues and runs them for a single document during form submissions or
      document distribution whenever a version mismatch is detected — projects don't call
      anything directly here.
    - **On-demand, collection-wide (bulk migration)**: To re-run patch logics across every
      existing document in a collection, call the public `queueGroupPatch({ path, patchType:
      "patch-logics", appVersion })` (see the [Group Patch Engine](#group-patch-engine-queuegrouppatch-getgrouppatchprogress-backfillpatchconfig)
      below). Progress can be polled with `getGroupPatchProgress`.
- **Asynchronous Execution**: They run asynchronously via Pub/Sub to ensure high performance.
- **Version-gating**: In both cases a `PatchLogicConfig` only fires when `config.version <=`
  the current `appVersion` **and** the document's `@dataVersion` is older than `config.version`.
  After a successful patch, the document's `@dataVersion` is bumped so it won't run again.
- **Versioning**:
    - **`@dataVersion`**: Incremented automatically after a patch is successfully applied.
    - **`minDataVersion`**: In `LogicConfig`, use this to ensure business logic only runs on compatible data.
    - **`obsoleteStartingFromVersion`**: In `LogicConfig`, use this to retire old logic based on the `appVersion`.
- **Transactions**: Executed within Firestore transactions to ensure data integrity.

### Group Patch Engine (`queueGroupPatch`, `getGroupPatchProgress`, `BackFillPatchConfig`)

Emberflow ships with a generic, collection-wide batch engine for running a patch over every
document in a collection (paging 500 docs at a time, tracking progress, and self-rescheduling
over Pub/Sub until done). Each run is identified by a `patchType`:

- **`"back-fill"`**: a version-free, one-time bulk back-fill. The actual work is delegated to a
  `BackFillPatchConfig` resolved by `backFillPatchName`. Emberflow ships with a built-in
  `ancestorIdsPatchConfig` (named `"ancestor-ids"`) that populates the `@entity`/ancestor id
  fields used internally — it is **always registered automatically**, so you can trigger it with
  `queueGroupPatch` at any time without registering it yourself. `appVersion` is **not** used for
  `back-fill` runs (it's only required for `"patch-logics"`).
- **`"patch-logics"`**: runs `runPatchLogics(appVersion, path)` for every document in the
  collection, useful for bulk-applying `patchLogicConfigs` migrations.

#### 1. Register a custom `BackFillPatchConfig`

```typescript
import { BackFillPatchConfig } from "emberflow/src/types";

const myBackFill: BackFillPatchConfig = {
  name: "my-back-fill", // used as backFillPatchName; must be unique
  patchFn: async (collectionPath, docs) => {
    // Bulk-update `docs` here, e.g. via a single db.batch() commit.
  },
};

export const backFillPatchConfigs: BackFillPatchConfig[] = [myBackFill];
```

Pass `backFillPatchConfigs` to `initializeEmberFlow` (see step 2 above). The built-in
`"ancestor-ids"` config is always registered automatically; registering a config with a
duplicate name, or the reserved name `"ancestor-ids"`, throws during initialization.

#### 2. Trigger a group patch

```typescript
import { queueGroupPatch } from "emberflow";

// Kick off the built-in ancestor-ids back-fill for a collection
await queueGroupPatch({
  path: "/users/user123/feeds",
  patchType: "back-fill",
  backFillPatchName: "ancestor-ids",
});

// Kick off your own back-fill
await queueGroupPatch({
  path: "/users/user123/feeds",
  patchType: "back-fill",
  backFillPatchName: "my-back-fill",
});

// Bulk-apply patch logics for a target appVersion
await queueGroupPatch({
  path: "/users/user123/feeds",
  patchType: "patch-logics",
  appVersion: "1.2.0",
});
```

`queueGroupPatch` accepts either a collection path or a document path (in which case the parent
collection is derived). There is no guard/auth on it — it's meant to be called from your own
trusted code (e.g. an admin-only Cloud Function or script). Placeholder paths (e.g.
`/users/{userId}/feeds`) are automatically hydrated into concrete collection paths before patching.

> If `backFillPatchName` doesn't resolve to a registered `BackFillPatchConfig` (or a
> `"patch-logics"` run is missing its `appVersion`), the run is set to status `"error"` — there is
> no silent default.

##### Trigger from the Firebase Console / CLI (no code)

If you'd rather kick off a run manually — from the Firebase Console, the `gcloud`/Firebase CLI, or
an admin script — Emberflow ships a Firestore-document trigger, `onGroupPatchRequests`, that wraps
`queueGroupPatch` for you. Simply **create** a document under
`@emberflow/internal/group-patch-requests/{requestId}` and the function will call `queueGroupPatch`
with its fields (keeping the full locking / progress / path-hydration behaviour):

| Field               | Required | Description                                                        |
|---------------------|----------|--------------------------------------------------------------------|
| `path`              | yes      | Collection path (or a document path, whose parent is derived).     |
| `patchType`         | yes      | `"back-fill"` or `"patch-logics"`.                                  |
| `backFillPatchName` | for back-fills | The `BackFillPatchConfig` name, e.g. `"ancestor-ids"`.       |
| `appVersion`        | for patch-logics | Target `appVersion` for the `"patch-logics"` run.         |
| `resetStatus`       | no       | When `true` (boolean) or `"true"` (string), all status docs for this `patchType`/`backFillPatchName` are stamped to `"reset"` (clearing `error`/`count`/`lastPatchedId`) **before** the run, so a settled (`completed`/`error`) patch restarts from scratch. |

> **Restarting a settled run (`resetStatus`)**: A `"completed"`/`"error"` patch is otherwise treated
> as done and won't re-run. Setting `resetStatus: true` locates the matching status doc(s) via a
> field query on `patchType` + `backFillPatchName` and stamps them to `"reset"`, which the normal
> queueing flow then restarts. All anti-runaway guards (circuit breaker, cursor hard-stop) stay in
> place. A patch that is still **in flight** (`queued`/`running`/`hydrating`) is never restarted, so
> a re-trigger cannot spawn an overlapping chain.

For example, from the command line:

```sh
# Back-fill (Firebase CLI)
firebase firestore:documents:create \
  "@emberflow/internal/group-patch-requests/$(date +%s)" \
  --data '{"path":"/users/user123/feeds","patchType":"back-fill","backFillPatchName":"ancestor-ids"}'

# patch-logics for a target appVersion (gcloud)
gcloud firestore documents create \
  "projects/<projectId>/databases/(default)/documents/@emberflow/internal/group-patch-requests/$(date +%s)" \
  --fields 'path="/users/user123/feeds",patchType="patch-logics",appVersion="1.2.0"'
```

Or, in the **Firebase Console**, go to Firestore → create a document under
`@emberflow/internal/group-patch-requests` with the fields above. The trigger validates `path`/`patchType`
(logging and ignoring malformed requests) and then delegates to `queueGroupPatch`, so all the
safeguards from the programmatic path still apply. You can override its
region/memory/timeout via `projectConfig.functionsConfig.onGroupPatchRequests`.

#### 3. Track progress

```typescript
import { getGroupPatchProgress } from "emberflow";

const progress = await getGroupPatchProgress({
  collectionPath: "/users/user123/feeds",
  patchType: "back-fill",
  backFillPatchName: "ancestor-ids",
});
// progress?.status -> "running" | "completed" | "error" | "reset"
```

Progress is tracked independently per `patchType`/`backFillPatchName`, so different patches
running against the same collection never clobber each other's status. The status doc lives at
`@emberflow/internal/group-patches/<collection>_back-fill_<backFillPatchName>` (or
`..._patch-logics` for `"patch-logics"` runs).

> **Wildcard/placeholder paths are not tracked.** A placeholder path (e.g.
> `/users/{userId}/feeds`) never patches a document itself — it is only hydrated into concrete
> collections, each of which gets its own status doc + in-flight guard. Therefore no status doc is
> created for the placeholder path, and `getGroupPatchProgress` returns `undefined` for it. Query
> progress on the concrete collection paths (e.g. `/users/user123/feeds`) instead.

> **Placeholder-safe hydration.** When a placeholder path is hydrated into concrete document paths,
> Emberflow skips re-queueing any hydrated path that *still* contains a `{`. A leftover `{` means a
> real document id literally contains `{` (usually bad data written from an un-hydrated path);
> re-queueing it would hydrate again and loop forever, so the path is skipped and a warning is
> logged instead.

### Creating View Docs Manually (`createViewDoc`)

Emberflow normally keeps `@views` documents (the links that let a source document fan its changes
out to denormalized views) in sync automatically through **View Logics**. When you need to
materialize one of these links **by hand** — most commonly inside a
[`BackFillPatchConfig`](#group-patch-engine-queuegrouppatch-getgrouppatchprogress-backfillpatchconfig)
that back-fills views for documents created before a view existed — use the public `createViewDoc`
helper:

```typescript
import { createViewDoc } from "emberflow";

// Link the source document `users/1234` to a view destination.
// - map/document view:            "servers/123#createdBy"
// - array-map (collection) view:  "users/1/posts/9#followers[1234]"
const logicResultDocs = createViewDoc("users/1234", "servers/123#createdBy");
```

`createViewDoc(srcPath, viewDstPath)` returns an array of `LogicResultDoc`s describing the `@views`
document(s) to create:

- It resolves the source and destination **entities** from the given paths and looks up the
  matching registered `ViewDefinition` (using the latest version when several match). The
  `srcProps` and `destEntity` stored in the resulting `@views` document are taken from that
  `ViewDefinition` — **not** from caller-supplied values — so the link is guaranteed to be
  consistent with the framework's own view logic.
- For **array-map** view destinations (e.g. `...#followers[1234]`), it also emits an instruction
  that registers the source id in the destination's `@`-prefixed array, mirroring the automatic
  view-creation path.
- It **throws** if the source/destination entity can't be resolved from the paths, or if no
  matching `ViewDefinition` is registered.

> The returned docs are meant to be **distributed through the normal Emberflow pipeline** (e.g.
> returned as the `documents` of a patch/back-fill `LogicResult`), **not** written directly to
> Firestore.

### Collection Cleanup (`cleanupConfigs`, `CleanupConfig`)

Emberflow ships with a single, scheduled `cleanupCollections` Cloud Function that runs **every
hour** and purges stale documents based on declarative rules. Instead of writing a bespoke
scheduled function for each collection you want to prune, you describe *what* to delete with a
`CleanupConfig` and Emberflow handles the *how* (querying, batching, recursive subtree deletion,
and self-paced iteration).

Two layers of rules are merged and executed by the same runner:

1. **Built-in (framework) rules** — always active. They keep Emberflow's own internal
   bookkeeping collections tidy (Pub/Sub `processedIds`, metric `executions`/`computations`,
   view-logic executions, and `@actions`). Realtime Database forms are pruned separately
   by `cleanupForms`; see **Form Cleanup** below.
2. **Project-supplied rules** — whatever you pass via the optional `cleanupConfigs` init option.
   These are appended to the built-in rules, so your rules run alongside them.

#### 1. Define a `CleanupConfig`

```typescript
import { CleanupConfig } from "emberflow/src/types";

export const cleanupConfigs: CleanupConfig[] = [
  {
    // Exact collection path, or a collection-group name when isCollectionGroup=true.
    collectionPath: "askJaris",
    // Match this subcollection name anywhere in Firestore (collection-group query).
    isCollectionGroup: true,
    // Timestamp/Date field compared against the computed cutoff.
    timestampField: "createdAt",
    // Delete docs whose timestampField is older than (value · unit).
    // unit is one of "hours" | "days" | "months".
    olderThan: { value: 1, unit: "months" },
    // Optional extra server-side filters, ANDed with the age threshold.
    conditions: [
      { fieldName: "hasTopic", operator: "==", value: false },
    ],
    // recursive defaults to true: each matched doc is deleted with its whole
    // subtree. Set to false to delete only the matched documents.
    recursive: true,
    // syncViews defaults to false: set to true to automatically queue view logics
    // deletion events via queueRunViewLogics for all purged documents, keeping
    // denormalized views in other collections and reverse @views links in sync.
    syncViews: true,
    // Optional targetVersion / appVersion for view-logic execution (defaults to "1.0.0").
    targetVersion: "1.0.0",
    appVersion: "1.0.0",
  },
];
```

Then pass `cleanupConfigs` to `initializeEmberFlow` (see step 2 in **Usage** above).

#### 2. How it Works

- **Scheduling**: A single `cleanupCollections` scheduled function runs `every 1 hours`. You can
  override its schedule/region/memory/timeout via `projectConfig.functionsConfig.cleanupCollections`.
- **Cutoff computation**: `olderThan` is converted to a cutoff `Date`; documents whose
  `timestampField` is `< cutoff` are selected. `"months"` is calendar-aware (it subtracts
  calendar months rather than a fixed number of days).
- **Extra filters (`conditions`)**: Optional `QueryCondition` entries (`{ fieldName, operator,
  value }`) are ANDed with the age threshold as additional server-side `where` clauses.
- **Deletion mode (`recursive`)**: Defaults to `true`, deleting each matched document together
  with its entire subtree. Set `recursive: false` to delete only the matched documents (leaving
  any subcollections untouched).
- **View Synchronization (`syncViews`)**: When `syncViews: true`, Emberflow automatically dispatches
  deletion events to `queueRunViewLogics` for all purged documents. It preserves `@views` metadata
  during batch deletion so view logics can propagate deletions to all target collections and purge
  reverse `@views` links, preventing orphaned denormalized data.
- **Isolation**: Each config is executed independently inside its own `try/catch`, so a failure
  in one rule (e.g. a missing index) won't stop the others; failures are logged and the number of
  deleted documents per collection is reported to the logs.

> **Composite indexes**: Collection-group queries and any `conditions` combined with the
> timestamp filter may require composite Firestore indexes in your project. Emberflow's own
> collection-group cleanup fields are covered by the shipped `firestore.indexes.json` fragment
> (see **Firestore Indexes** below); composite indexes for your **own** cleanup configs must be
> declared in your project's `firestore.indexes.json` and deployed with
> `firebase deploy --only firestore:indexes`. If a rule fails, check the function logs for an
> index-creation link.


### Form Cleanup (`cleanupForms`, `projectConfig.formsCleanup`)

Every form a client submits is written to `forms/{uid}/{formId}` in the Realtime Database.
A separate scheduled `cleanupForms` function (hourly, at minute 30) deletes forms by their
**own age**, whatever their `@status` and whether or not they ever produced an `@actions`
doc. That includes forms that ended in `validation-error`, `security-error`, `cancelled` or
`error`, and forms stuck in `submit` or `processing`.

- **Age**: read from the form key. Clients create forms with `push()`, and a push ID's first
  8 characters encode its creation time, so the function queries
  `orderByKey().endAt(<cutoff>)` and needs no `.indexOn` rule. Keys that are not push IDs
  are never deleted (they are counted as `skipped` in the log).
- **Users**: listed with one shallow REST read of `forms/`, so no form data is downloaded
  just to find the uids.
- **Budget**: each run stops between pages after `timeBudgetSeconds` or
  `maxDeletesPerRun`, and the next run continues. Runs start from a random user.
- **Config** (all optional):

```typescript
projectConfig.formsCleanup = {
  disabled: false,                      // true turns the run into a no-op
  olderThan: {value: 7, unit: "days"},  // default 7 days
  maxDeletesPerRun: 200_000,
  timeBudgetSeconds: 420,               // the function's timeout is 540 s
  userConcurrency: 4,
};
```

Override the schedule, memory or timeout with `projectConfig.functionsConfig.cleanupForms`.

> Before 2.5.0, forms were deleted only when the matching `@actions` doc was deleted, so
> forms that never produced an action were kept forever. If you upgrade with a large
> backlog, the first runs work through it at up to `maxDeletesPerRun` an hour.

### Firestore Indexes (`firestore.indexes.json`)

Emberflow's internal collection-group cleanup queries
(`computations`/`createdAt`, `executions`/`execDate`, `processedIds`/`timestamp`) require
single-field indexes at `COLLECTION_GROUP` scope, which Firestore does **not** auto-create. To
avoid manual `COLLECTION_GROUP_ASC` exemptions, Emberflow ships those index definitions as a static
`firestore.indexes.json` fragment at the root of the package.

Emberflow only declares the indexes **its own internal queries require**. It does **not** manage
your application's indexes — you keep those in your own `firestore.indexes.json`. This gives a
single, unambiguous owner for every index: Emberflow owns the framework indexes, your app owns the
rest.

The shipped fragment contains single-field `fieldOverrides` that enable Emberflow's internal
collection-group queries while preserving the collection-scope single-field indexes other queries
still rely on.

#### Option A — Merge with the `emberflow-indexes` CLI (recommended)

Emberflow ships an `emberflow-indexes` binary that merges the shipped fragment into your
project's `firestore.indexes.json` for you, so you never have to hand-copy the overrides.
Run it via `npx` from the directory that holds your `firestore.indexes.json`:

```bash
npx emberflow-indexes merge
```

By default it reads `firestore.indexes.json` in the current directory (creating it from an empty
base if it doesn't exist), merges in Emberflow's required overrides, and writes the file back.
Useful flags:

- `-p, --path <file>` — path to your `firestore.indexes.json` (default: `firestore.indexes.json`).
- `-o, --out <file>` — where to write the merged result (default: same as `--path`).
- `-f, --fragment <file>` — path to Emberflow's fragment (default: the copy shipped in the package).
- `--dry-run` — print the merged result to stdout without writing to disk.

The merge is safe to run repeatedly: it is keyed by `(collectionGroup, fieldPath)`, so it never
creates a second override for the same field. If your file already has an override for one of
Emberflow's fields, the CLI **unions the scope/order rows** into your existing entry (rather than
clobbering it), and it leaves all of your own indexes untouched.

Wire it into a Firebase **`predeploy`** hook so your indexes are always up to date before every
deploy:

```json
// firebase.json
{
  "firestore": {
    "indexes": "firestore.indexes.json",
    "predeploy": [
      "npx emberflow-indexes merge"
    ]
  }
}
```

Then deploy as usual:

```bash
firebase deploy --only firestore:indexes
```

#### Option B — Merge manually

If you'd rather not run the CLI, merge Emberflow's fragment into your project's
`firestore.indexes.json` by hand. The fragment lives at
`node_modules/emberflow/firestore.indexes.json` and looks like:

```json
{
  "indexes": [],
  "fieldOverrides": [
    {
      "collectionGroup": "computations",
      "fieldPath": "createdAt",
      "indexes": [
        { "queryScope": "COLLECTION", "order": "ASCENDING" },
        { "queryScope": "COLLECTION", "order": "DESCENDING" },
        { "queryScope": "COLLECTION_GROUP", "order": "ASCENDING" },
        { "queryScope": "COLLECTION_GROUP", "order": "DESCENDING" }
      ]
    }
    // ...executions/execDate and processedIds/timestamp
  ]
}
```

Add its `indexes` and `fieldOverrides` entries alongside your own, then deploy:

```bash
firebase deploy --only firestore:indexes
```

#### Notes

- **Field overrides**: When you add one of Emberflow's `fieldOverrides` for a field, it **replaces**
  the field's automatic single-field index config — that's why each override keeps the `COLLECTION`
  scope rows in addition to `COLLECTION_GROUP`, so collection-scope queries keep working. When
  merging manually, never create two overrides for the same `(collectionGroup, fieldPath)`; union
  the scope rows into a single entry (the CLI does this for you).
- **Idempotent**: both the CLI merge and `firebase deploy --only firestore:indexes` are declarative
  — unchanged entries are left as-is, so re-running/re-deploying is safe.
- **Async builds**: A deploy only *requests* an index; it then sits in **Building** in the Firestore
  console until Firestore finishes, so it may not be usable immediately after the deploy.

## Release Notes

### 2.4.0

- **New opt-in `projectConfig.logicErrorFormStatus`** (`"finished"` default, `"thrown-only"`, `"all"`): lets a logic
  error end the form as `"error"` with a `logic-error:` message. Default behaviour is unchanged. See
  [Form status when a logic errors](#form-status-when-a-logic-errors).
- **`LogicResult.thrown?: boolean`**: optional marker Emberflow sets on results built from a thrown exception
  (a value a logic returns itself is stripped).
  Additive; existing logics compile unchanged. It is not written to `@actions/{actionId}/logicResults`.
- **Fix:** `onFormSubmit`'s outer catch now writes a readable string to `@messages` instead of the raw error object.
  After the business-logic transaction has committed, `contention` / `aborted` in that string are rewritten to
  `conflict` / `stopped` so clients can't auto-retry on top of saved changes (all modes, including the default).
- An unknown `logicErrorFormStatus` value logs one warning and falls back to `"finished"`.

## Technical Debt

The following items are tracked for future releases:

- **`queueRunPatchLogics` error semantics**: `queueRunPatchLogics` still stops at the first failed publish and skips subsequent paths (retaining pre-2.3.0 behavior).
- **Patch transaction retry behavior**: In `src/logics/patch-logics.ts:207`, view-logic publishing occurs inside the patch transaction. Because `queueRunViewLogics` attempts all documents before throwing, a publish failure occurs after attempted publishes; a patch transaction retry will republish view messages (view-logic merges and deletes are idempotent).
- **`_mockable.queueRunViewLogics` parameter naming**: In `src/index-utils.ts:89`, the wrapper names its parameters `(appVersion, targetVersion, docs)` while forwarding positionally to `(targetVersion, appVersion, docs)`.
- **Package `types` path**: `package.json` specifies `"types": "lib/index.d.js"` rather than `"lib/index.d.ts"`.
- **Compiled test artifacts**: TypeScript compiles `src/tests/**` into `lib/tests/**`, which are bundled in the published npm tarball under `files: ["lib/"]`.

## Reference

For more detailed examples on how to set up these configuration files, you can check the `src/sample-custom` folder in the Emberflow repository.

