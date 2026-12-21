import type {ScheduledEvent} from "firebase-functions/v2/scheduler";
import {admin, projectConfig, rtdb} from "../index";
import {FormsCleanupConfig} from "../types";
import {computeCutoffDate} from "./cleanup";
import {runWithConcurrency} from "./concurrency";

/** Firebase push-ID alphabet. Its ASCII order matches time order. */
const PUSH_CHARS = "-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz";
const PUSH_ID_REGEX = /^[-0-9A-Za-z_]{20}$/;
const PAGE_SIZE = 500;

export const FORMS_CLEANUP_DEFAULTS: Required<FormsCleanupConfig> = {
  disabled: false,
  olderThan: {value: 7, unit: "days"},
  maxDeletesPerRun: 200_000,
  timeBudgetSeconds: 420,
  userConcurrency: 4,
};

/**
 * Encodes a millisecond time as the 8-character prefix a push ID made then starts with.
 * @param {number} ms Milliseconds since the epoch.
 * @return {string} The 8-character push-ID time prefix.
 */
export function encodePushIdTime(ms: number): string {
  let now = Math.floor(ms);
  const chars = new Array<string>(8);
  for (let i = 7; i >= 0; i--) {
    chars[i] = PUSH_CHARS.charAt(now % 64);
    now = Math.floor(now / 64);
  }
  return chars.join("");
}

/**
 * Returns the creation time of a push ID.
 * @param {string} key An RTDB key.
 * @return {number | undefined} Milliseconds since the epoch, or undefined when the key
 *   is not a push ID.
 */
export function decodePushIdTime(key: string): number | undefined {
  if (!PUSH_ID_REGEX.test(key)) {
    return undefined;
  }
  let ms = 0;
  for (let i = 0; i < 8; i++) {
    ms = ms * 64 + PUSH_CHARS.indexOf(key.charAt(i));
  }
  return ms;
}

export interface PruneUserFormsOptions {
  cutoffMs: number;
  /** Stop paging once this returns true (checked between pages). */
  shouldStop: () => boolean;
  /** Called with the number of forms deleted in each page. */
  onDeleted: (count: number) => void;
}

export interface PruneUserFormsResult {
  deleted: number;
  skipped: number;
}

/**
 * Deletes `forms/{uid}/{formId}` entries created before `cutoffMs`, judged by the
 * push-ID key alone, whatever the form's status and whether an `@actions` doc exists.
 * Keys that are not push IDs are never deleted.
 * @param {string} uid The user whose forms to prune.
 * @param {PruneUserFormsOptions} options Cutoff, stop check and delete callback.
 * @return {Promise<PruneUserFormsResult>} How many forms were deleted and skipped.
 */
export async function pruneUserForms(
  uid: string,
  {cutoffMs, shouldStop, onDeleted}: PruneUserFormsOptions,
): Promise<PruneUserFormsResult> {
  const userRef = rtdb.ref(`forms/${uid}`);
  const cutoffKey = encodePushIdTime(cutoffMs);
  let deleted = 0;
  let skipped = 0;
  let lastKey: string | undefined;

  while (!shouldStop()) {
    let query = userRef.orderByKey();
    if (lastKey !== undefined) {
      query = query.startAfter(lastKey);
    }
    const snapshot = await query.endAt(cutoffKey).limitToFirst(PAGE_SIZE).get();
    // snapshot.forEach keeps the query's key order, which startAfter relies on.
    const keys: string[] = [];
    snapshot.forEach((child) => {
      keys.push(child.key as string);
    });
    if (keys.length === 0) {
      break;
    }

    const updates: Record<string, null> = {};
    for (const key of keys) {
      const createdMs = decodePushIdTime(key);
      if (createdMs !== undefined && createdMs < cutoffMs) {
        updates[key] = null;
      } else {
        skipped++;
      }
    }
    const count = Object.keys(updates).length;
    if (count > 0) {
      await userRef.update(updates);
      deleted += count;
      onDeleted(count);
    }

    if (keys.length < PAGE_SIZE) {
      break;
    }
    lastKey = keys[keys.length - 1];
  }

  return {deleted, skipped};
}

/**
 * Lists the uids under `forms/` without downloading any form, using the RTDB REST
 * API's shallow read (the Admin SDK has none).
 */
export async function listFormUserIds(): Promise<string[]> {
  const emulatorHost = process.env.FIREBASE_DATABASE_EMULATOR_HOST;
  let url: URL;
  if (emulatorHost) {
    // Under the emulator rtdb.ref().toString() drops the namespace, so the REST
    // call has to name it with ?ns= (see emulatorNamespace).
    url = new URL(`http://${emulatorHost}/forms.json`);
    url.searchParams.set("ns", emulatorNamespace());
  } else {
    url = new URL(rtdb.ref().toString());
    url.pathname = `${url.pathname.replace(/\/$/, "")}/forms.json`;
  }
  url.searchParams.set("shallow", "true");

  let token = "owner"; // accepted by the Realtime Database emulator
  if (!emulatorHost) {
    const credential = admin.app().options.credential;
    if (!credential) {
      throw new Error("cleanupForms: the Admin app has no credential for the RTDB REST API");
    }
    token = (await credential.getAccessToken()).access_token;
  }

  const response = await fetch(url.toString(), {headers: {Authorization: `Bearer ${token}`}});
  if (!response.ok) {
    throw new Error(`cleanupForms: shallow read of forms/ failed with HTTP ${response.status}`);
  }
  const body = await response.json() as Record<string, unknown> | null;
  return Object.keys(body ?? {});
}

/**
 * The RTDB namespace the Admin app points at, as the emulator's ?ns= expects it.
 * @return {string} From databaseURL's ?ns= or first host label, else
 *   `<projectId>-default-rtdb`.
 */
export function emulatorNamespace(): string {
  const {databaseURL, projectId} = admin.app().options;
  if (databaseURL) {
    const parsed = new URL(databaseURL);
    return parsed.searchParams.get("ns") ?? parsed.hostname.split(".")[0];
  }
  return `${projectId ?? process.env.GCLOUD_PROJECT}-default-rtdb`;
}

/**
 * The forms cleanup settings with defaults filled in.
 * @return {Required<FormsCleanupConfig>} The resolved settings.
 */
export function resolveFormsCleanupConfig(): Required<FormsCleanupConfig> {
  return {...FORMS_CLEANUP_DEFAULTS, ...projectConfig?.formsCleanup};
}

/**
 * Scheduled cleanup of RTDB `forms/` by their own age. Runs separately from the
 * Firestore `cleanupCollections` (which deletes `@actions` docs) so forms that never
 * produced an action, or got stuck, are pruned too.
 * @param {ScheduledEvent} _event The scheduler event (unused).
 */
export async function cleanupForms(_event?: ScheduledEvent) {
  const config = resolveFormsCleanupConfig();
  if (config.disabled) {
    console.info("cleanupForms: disabled by projectConfig.formsCleanup");
    return;
  }
  const start = Date.now();
  const deadline = start + config.timeBudgetSeconds * 1000;
  const cutoffMs = computeCutoffDate(config.olderThan.value, config.olderThan.unit).getTime();

  const uids = await listFormUserIds();
  // Start from a random user so a run that hits its budget doesn't starve the tail.
  const offset = uids.length ? Math.floor(Math.random() * uids.length) : 0;
  const ordered = [...uids.slice(offset), ...uids.slice(0, offset)];

  let deleted = 0;
  let skipped = 0;
  let failedUsers = 0;
  const shouldStop = () => deleted >= config.maxDeletesPerRun || Date.now() >= deadline;
  const onDeleted = (count: number) => {
    deleted += count;
  };

  const results = await runWithConcurrency(ordered.map((uid) => async () => {
    if (shouldStop()) {
      return;
    }
    const result = await pruneUserForms(uid, {cutoffMs, shouldStop, onDeleted});
    skipped += result.skipped;
  }), config.userConcurrency);

  results.forEach((result, i) => {
    if (result.status === "rejected") {
      failedUsers++;
      console.error(`cleanupForms failed for forms/${ordered[i]}`, result.reason);
    }
  });

  const stoppedEarly = shouldStop() ? " (stopped at the run's budget; the next run continues)" : "";
  console.info(
    `cleanupForms: deleted ${deleted} forms (skipped ${skipped}) across ${uids.length} users ` +
    `in ${Math.round((Date.now() - start) / 1000)}s, ${failedUsers} users failed${stoppedEarly}`,
  );
}
