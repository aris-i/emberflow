import {
  Action,
  ActionType,
  GroupPatchType,
  Instructions,
  LogicActionType,
  LogicConfig,
  LogicErrorFormStatus,
  LogicResult,
  LogicResultDoc,
  MetricExecution,
  BackFillPatchConfig,
  RunBusinessLogicStatus,
  SecurityFn,
  TxnGet,
  ValidateFormResult,
} from "./types";
import {database, firestore} from "firebase-admin";
import {
  admin,
  db,
  logicConfigs,
  backFillPatchConfigs,
  patchLogicConfigs,
  projectConfig,
  securityConfigs,
  validatorConfigs,
  viewLogicConfigs,
  transformLogicResultDocIfNeeded,
} from "./index";
import {
  _mockable as _pathMockable,
  getDestPropAndDestPropId,
  findMatchingDocPathRegex,
  addAncestorIds,
} from "./utils/paths";
import {deepEqual} from "./utils/misc";
import {CloudFunctionsServiceClient} from "@google-cloud/functions";
import {BatchUtil, removeFieldsIfDocExists} from "./utils/batch";
import {queueSubmitForm} from "./utils/forms";
import {
  convertInstructionsToDbValues,
  isRemovalOnly,
  getGroupPatchStatusPath,
  mergeInstructions,
  queueForDistributionLater,
  queueGroupPatch,
  queueInstructions,
} from "./utils/distribution";
import type {FirestoreEvent} from "firebase-functions/v2/firestore";
import type {ScheduledEvent} from "firebase-functions/v2/scheduler";
import {
  findMatchingPatchLogicsByEntity,
  queueRunPatchLogics,
  runPatchLogics,
  versionCompare,
} from "./logics/patch-logics";
import {
  fillDeleteDocs,
  findMatchingViewLogics,
  queueRunViewLogics,
} from "./logics/view-logics";
import {FormData} from "emberflow-admin-client/lib/types";
import QueryDocumentSnapshot = firestore.QueryDocumentSnapshot;
import DocumentReference = FirebaseFirestore.DocumentReference;
import DocumentData = FirebaseFirestore.DocumentData;
import Reference = database.Reference;
import FieldValue = firestore.FieldValue;
import FieldPath = firestore.FieldPath;
import Timestamp = firestore.Timestamp;
import Transaction = firestore.Transaction;

/**
 * Maximum number of times a single group-patch chain is allowed to reschedule
 * itself before the circuit breaker aborts it. This is a defense-in-depth
 * backstop against a runaway backfill: normal completion happens when a page
 * comes back empty, and a non-advancing cursor is caught separately, so this
 * cap only trips on genuinely pathological, never-completing loops.
 */
export const MAX_GROUP_PATCH_ITERATIONS = 100_000;

export const _mockable = {
  getViewLogicConfigs: () => viewLogicConfigs,
  getPatchLogicConfigs: () => patchLogicConfigs,
  getOneTimePatchConfigs: () => backFillPatchConfigs,
  createNowTimestamp: () => admin.firestore.Timestamp.now(),
  saveMetricExecution: saveMetricExecution,
  getBatchUtil: () => BatchUtil.create(),
  getMaxGroupPatchIterations: () => MAX_GROUP_PATCH_ITERATIONS,
  distributeDoc: (logicResultDoc: LogicResultDoc, appVersion: string, batch?: BatchUtil, txn?: Transaction) => distributeDoc(logicResultDoc, appVersion, batch, txn),
  distributeFnNonTransactional: (docsByDstPath: Map<string, LogicResultDoc[]>, appVersion: string, isViewLogic?: boolean) => distributeFnNonTransactional(docsByDstPath, appVersion, isViewLogic),
  expandConsolidateAndGroupByDstPath: (logicDocs: LogicResultDoc[]) => expandConsolidateAndGroupByDstPath(logicDocs),
  queueRunViewLogics: (appVersion: string, targetVersion: string, docs: LogicResultDoc[]) => queueRunViewLogics(appVersion, targetVersion, docs),
  queueRunPatchLogics: (appVersion: string, ...dstPaths: string[]) => queueRunPatchLogics(appVersion, ...dstPaths),
};

export async function distributeDoc(
  logicResultDoc: LogicResultDoc,
  appVersion: string,
  batch?: BatchUtil,
  txn?: Transaction) {
  async function _delete(dstDocRef: DocumentReference) {
    if (batch) {
      await batch.deleteDoc(dstDocRef);
    } else if (txn) {
      await txn.delete(dstDocRef);
    } else {
      await dstDocRef.delete();
    }
  }

  async function _merge(dstDocRef: DocumentReference, data: DocumentData) {
    if (batch) {
      await batch.set(dstDocRef, data, {merge: true});
    } else if (txn) {
      txn.set(dstDocRef, data, {merge: true});
    } else {
      await dstDocRef.set(data, {merge: true});
    }
  }

  // Never creates the document: a merge that only removes a field would leave an
  // empty record behind when the document is already gone.
  async function _removeField(dstDocRef: DocumentReference, destProp: string, destPropId?: string) {
    const fieldPath = destPropId ? new FieldPath(destProp, destPropId) : new FieldPath(destProp);
    if (batch) {
      await batch.removeField(dstDocRef, fieldPath);
    } else if (txn) {
      if ((await dstDocRef.get()).exists) {
        txn.update(dstDocRef, fieldPath, FieldValue.delete());
      }
    } else {
      await removeFieldsIfDocExists(dstDocRef, [fieldPath]);
    }
  }

  async function processInstructions(instructions: Instructions, destProp?: string, destPropId?: string) {
    if (!txn) {
      return;
    }
    // Read outside the transaction: it may already hold writes, and Firestore
    // refuses transactional reads after those.
    if (isRemovalOnly(instructions) && !(await dstDocRef.get()).exists) {
      return;
    }

    const {updateData, removeData} = await convertInstructionsToDbValues(
      txn,
      instructions,
      destProp,
      destPropId
    );
    if (Object.keys(updateData).length > 0) {
      await _merge(dstDocRef, updateData);
    }
    if (Object.keys(removeData).length > 0) {
      await _merge(dstDocRef, removeData);
    }
  }

  const {
    action,
    doc,
    instructions,
    dstPath,
  } = logicResultDoc;

  const {basePath, destProp, destPropId} = getDestPropAndDestPropId(dstPath);

  const dstDocRef = db.doc(basePath);
  console.debug(`Distributing doc with Action: ${action}`);
  console.debug("Logic Result Doc: ", logicResultDoc);
  if (action === "delete") {
    if (destProp) {
      await _removeField(dstDocRef, destProp, destPropId);
    } else {
      await _delete(dstDocRef);
    }
    console.log(`Document deleted at ${dstPath}`);
  } else if (action === "merge" || action === "create") {
    if (instructions) {
      if (txn) {
        await processInstructions(instructions, destProp, destPropId);
      } else {
        await queueInstructions(dstPath, instructions);
      }
    }

    if (doc) {
      if (action === "create") {
        addAncestorIds(dstPath, doc);
      }
      let updateData: { [key: string]: any } = {};
      if (destProp) {
        if (destPropId) {
          updateData[destProp] = {[destPropId]: doc};
        } else {
          updateData[destProp] = doc;
        }
      } else {
        if (action === "create" && !doc?.["@dataVersion"]) {
          const {entity} = findMatchingDocPathRegex(dstPath);
          if (entity) {
            const matchingPatches = _mockable.getPatchLogicConfigs()
              .filter((patchLogicConfig) => {
                return entity === patchLogicConfig.entity;
              });
            if (matchingPatches && matchingPatches.length > 0) {
              doc["@dataVersion"] = matchingPatches.reduce((max, patch) => {
                // skip if patch.version > appVersion
                if (appVersion !== "no_app_version" && versionCompare(patch.version, appVersion) > 0) {
                  return max;
                }

                return versionCompare(patch.version, max) > 0 ? patch.version : max;
              }, "0.0.0");
            }
          }
        }
        updateData = {
          ...doc,
          "@id": dstDocRef.id,
          ...(action === "create" ? {"@dateCreated": Timestamp.now()} : {}),
        };
      }
      await _merge(dstDocRef, updateData);

      console.log(`Document merged to ${dstPath}`);
    }
  } else if (action === "submit-form") {
    if (txn) {
      console.debug("Submit-form in transactional logic result will be handled after transaction success");
    } else {
      console.debug("Queuing submit form...");
      await queueSubmitForm({
        ...doc,
        "@docPath": dstPath,
      } as FormData);
    }
  }
}

export async function distributeFnNonTransactional(docsByDstPath: Map<string, LogicResultDoc[]>, appVersion: string, skipReturn = false) {
  const distributedDocs: LogicResultDoc[] = [];
  const batch = BatchUtil.create();
  if (!skipReturn) {
    await fillDeleteDocs([...docsByDstPath.values()].flat(), appVersion);
  }
  for (const dstPath of Array.from(docsByDstPath.keys()).sort()) {
    console.log(`Documents for path ${dstPath}:`);
    const resultDocs = docsByDstPath.get(dstPath);
    if (!resultDocs) continue;
    for (const resultDoc of resultDocs) {
      if (!skipReturn) {
        distributedDocs.push(resultDoc);
      }
      await distributeDoc(resultDoc, appVersion, batch);
    }
  }

  if (batch.pendingWrites > 0) {
    console.log(`Committing final batch of ${batch.pendingWrites} writes...`);
    await batch.commit();
  }

  return distributedDocs;
}

export async function distributeLater(docsByDstPath: Map<string, LogicResultDoc[]>, appVersion: string, targetVersion: string) {
  console.log("Submitting to form for later processing...");
  const documents = Array.from(docsByDstPath.values()).flat();
  await queueForDistributionLater(appVersion, targetVersion, ...documents);
}

export async function validateForm(
  entity: string,
  form: FirebaseFirestore.DocumentData,
  targetVersion: string,
): Promise<ValidateFormResult> {
  let hasValidationError = false;
  console.info(`Validating form for entity ${entity}`);
  const validatorFn = validatorConfigs
    .filter((config) => {
      const isWithinAppVersion = versionCompare(config.version, targetVersion) <= 0;

      return config.entity === entity &&
        isWithinAppVersion;
    }).sort((a, b) => versionCompare(b.version, a.version))[0]
    ?.validatorFn;
  if (!validatorFn) {
    console.log(`No validator found for entity ${entity}`);
    return [false, {}];
  }
  const validationResult = await validatorFn(form);

  // Check if validation failed
  if (validationResult && Object.keys(validationResult).length > 0) {
    console.log(`Document validation failed: ${JSON.stringify(validationResult)}`);
    hasValidationError = true;
  }
  return [hasValidationError, validationResult];
}

export function getFormModifiedFields(form: DocumentData, document: DocumentData): DocumentData {
  const modifiedFields: DocumentData = {};

  for (const key in form) {
    if (key.startsWith("@")) continue;
    if (!(key in document) || !deepEqual(document[key], form[key])) {
      modifiedFields[key] = form[key];
    }
  }

  return modifiedFields;
}

export async function delayFormSubmissionAndCheckIfCancelled(delay: number, formRef: Reference) {
  let cancelFormSubmission = false;
  console.log(`Delaying document for ${delay}ms...`);
  await formRef.update({"@status": "delay"});
  await new Promise((resolve) => setTimeout(resolve, delay));
  // Re-fetch document from Firestore
  const updatedSnapshot = await formRef.get();
  const updatedDocument = updatedSnapshot.val();
  console.log("Re-fetched document from Firestore after delay:\n", updatedDocument);
  // Check if form status is "cancel"
  if (updatedDocument["@status"] === "cancel") {
    cancelFormSubmission = true;
  }
  return cancelFormSubmission;
}

function getMatchingLogics(actionType: ActionType, modifiedFields: DocumentData,
  document: DocumentData, entity: string, metadata: Record<string, any>, appVersion: string) {
  const docDataVersion = document["@dataVersion"] || appVersion;
  const matchingLogics = logicConfigs.filter((logic) => {
    const isObsolete = logic.obsoleteStartingFromVersion ?
      versionCompare(appVersion, logic.obsoleteStartingFromVersion) >= 0 :
      logic.obsoleteAfterVersion ?
        versionCompare(appVersion, logic.obsoleteAfterVersion) > 0 :
        false;

    const effectiveMinDataVersion = logic.minDataVersion || logic.version;
    const isWithinAppVersion = versionCompare(logic.version, appVersion) <= 0;
    const isDataCompatible = versionCompare(docDataVersion, effectiveMinDataVersion) >= 0;

    return (
      (logic.actionTypes === "all" || logic.actionTypes.includes(actionType as LogicActionType)) &&
        (logic.modifiedFields === "all" || logic.modifiedFields.some((field) => field in modifiedFields)) &&
        (logic.entities === "all" || logic.entities.includes(entity)) &&
      (logic.addtlFilterFn ? logic.addtlFilterFn(actionType, modifiedFields, document, entity, metadata) : true) &&
      !isObsolete &&
      isWithinAppVersion &&
      isDataCompatible
    );
  });

  // Let's group by name
  const nameIndex = new Map<string, number>();
  return matchingLogics.reduce((acc, logicConfig) => {
    const {name} = logicConfig;
    if (!nameIndex.has(name)) {
      const length = acc.push(logicConfig);
      nameIndex.set(name, length-1);
    } else {
      const index = nameIndex.get(name);
      const logicConfigPrev = acc[index!];
      if (versionCompare(logicConfigPrev.version, logicConfig.version) < 0) {
        acc[index!] = logicConfig; // Replace with the latest version
      }
    }
    return acc;
  }, [] as LogicConfig[]);
}

export const isTransactionContentionError = (error: unknown): boolean => {
  const {code, message} = (error || {}) as {code?: number | string, message?: string};
  return code === 10 || code === "10" || code === "aborted" ||
    /10 ABORTED|Too much contention|cross-transaction contention/i.test(message || "");
};

export async function executeLogicWithMetrics(
  name: string,
  fn: () => Promise<LogicResult>,
  version?: string,
  shouldRethrow?: (error: unknown) => boolean,
): Promise<LogicResult> {
  const start = performance.now();
  try {
    // A logic can't mark its own result as thrown: the marker only comes from the catch path below.
    const {thrown: _thrown, ...result} = await fn();
    const end = performance.now();
    const execTime = end - start;
    return {
      ...result,
      name: result.name || name,
      execTime,
      ...(version ? {version} : {}),
      timeFinished: admin.firestore.Timestamp.now(),
    };
  } catch (e) {
    if (shouldRethrow?.(e)) {
      throw e;
    }
    console.error(`Error in logic "${name}":`, e);
    const end = performance.now();
    const execTime = end - start;
    return {
      name,
      status: "error" as const,
      documents: [],
      execTime,
      ...(version ? {version} : {}),
      message: (e as Error).message,
      timeFinished: admin.firestore.Timestamp.now(),
      thrown: true,
    };
  }
}

export const LOGIC_ERROR_MESSAGE_PREFIX = "logic-error:";
export const LOGIC_ERROR_MAX_MESSAGE_LENGTH = 200;
export const LOGIC_ERROR_MAX_LISTED_LOGICS = 10;
export const LOGIC_ERROR_MAX_NAME_LENGTH = 100;

// Returns the logic results that should turn the form status into "error" for
// the given mode. "finished" (the default, also used for unknown values) never
// does; "thrown-only" uses results built from a thrown exception; "all" uses
// every result with status "error".
export function getFormErrorLogicResults(
  mode: LogicErrorFormStatus | undefined,
  logicResults: LogicResult[],
): LogicResult[] {
  if (mode === "thrown-only") {
    return logicResults.filter((result) => result.status === "error" && result.thrown === true);
  }
  if (mode === "all") {
    return logicResults.filter((result) => result.status === "error");
  }
  return [];
}

// Removes the words older clients auto-retry on ("contention", "aborted") so a
// "logic-error:" message can never trigger a resubmit. Newlines become spaces.
function sanitizeClientText(text: string): string {
  return rewriteRetryWords(text.replace(/[\r\n]+/g, " "));
}

// Rewrites the words older clients auto-retry on (case-insensitive):
// "contention" -> "conflict", "aborted" -> "stopped".
export function rewriteRetryWords(text: string): string {
  return text
    .replace(/contention/gi, "conflict")
    .replace(/aborted/gi, "stopped");
}

const LOGIC_ERROR_FORM_STATUS_VALUES: readonly LogicErrorFormStatus[] = ["finished", "thrown-only", "all"];
const warnedLogicErrorFormStatusValues = new Set<string>();

// Returns the effective logicErrorFormStatus. Unset means "finished". An unknown
// value (e.g. a typo like "thrown_only") logs one warning per value and falls
// back to "finished".
export function resolveLogicErrorFormStatus(mode: unknown): LogicErrorFormStatus {
  if (mode === undefined || mode === null) {
    return "finished";
  }
  if ((LOGIC_ERROR_FORM_STATUS_VALUES as readonly unknown[]).includes(mode)) {
    return mode as LogicErrorFormStatus;
  }
  const key = String(mode);
  if (!warnedLogicErrorFormStatusValues.has(key)) {
    warnedLogicErrorFormStatusValues.add(key);
    console.warn(`Unknown projectConfig.logicErrorFormStatus value "${key}"; ` +
      `expected one of ${LOGIC_ERROR_FORM_STATUS_VALUES.map((v) => `"${v}"`).join(", ")}. Falling back to "finished".`);
  }
  return "finished";
}

function truncate(text: string, maxLength: number): string {
  return text.length > maxLength ? `${text.slice(0, maxLength - 3)}...` : text;
}

// Builds the client-facing "@messages" text for a form that ends as "error"
// because of logic errors. The full exception text stays in the server log
// ("Error in logic ...") and in @actions/{id}/logicResults.
export function buildLogicErrorFormMessage(errorLogicResults: LogicResult[]): string {
  const listed = errorLogicResults.slice(0, LOGIC_ERROR_MAX_LISTED_LOGICS).map(({name, message}) => {
    const text = truncate(sanitizeClientText(message || "(no message)"), LOGIC_ERROR_MAX_MESSAGE_LENGTH);
    return `${truncate(sanitizeClientText(name || "(unnamed logic)"), LOGIC_ERROR_MAX_NAME_LENGTH)}: ${text}`;
  });
  const remaining = errorLogicResults.length - listed.length;
  if (remaining > 0) {
    listed.push(`(+${remaining} more)`);
  }
  const message = `${LOGIC_ERROR_MESSAGE_PREFIX} Some changes from this form may already be saved; check before trying again. ` +
    `Failed logics: ${listed.join("; ")}`;
  // Final pass: names and joins must not reintroduce retry words either.
  return sanitizeClientText(message);
}

// Turns anything caught by onFormSubmit's outer catch into a readable string
// for "@messages" (never an object or "[object Object]").
export function toReadableErrorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message || error.name || "Unknown error";
  }
  if (typeof error === "string") {
    return error || "Unknown error";
  }
  if (error && typeof error === "object") {
    const {message} = error as {message?: unknown};
    if (typeof message === "string" && message) {
      return message;
    }
    try {
      const json = JSON.stringify(error);
      if (json && json !== "{}") {
        return json;
      }
    } catch (_e) {
      // fall through
    }
    return "Unknown error";
  }
  return error === undefined || error === null ? "Unknown error" : String(error);
}

export const runBusinessLogics = async (
  txnGet: TxnGet,
  action: Action,
  appVersion: string,
): Promise<RunBusinessLogicStatus> => {
  const {actionType, modifiedFields, document, eventContext: {entity}, metadata} = action;

  const matchingLogics = getMatchingLogics(
    actionType, modifiedFields, document, entity, metadata, appVersion
  );
  if (matchingLogics.length === 0) {
    console.log("No matching logics found");
    return {status: "no-matching-logics", logicResults: []};
  }

  const sharedMap = new Map<string, any>();

  // When a transactional read is aborted due to contention the transaction can
  // no longer commit. Rethrow so Firestore retries the whole transaction right
  // away, instead of logging an error for an attempt that will be discarded and
  // running the remaining logics for nothing.
  let txnReadAbortError: unknown;
  const trackedTxnGet = {
    ...txnGet,
    get: async (ref: unknown) => {
      try {
        return await (txnGet.get as (r: unknown) => Promise<unknown>)(ref);
      } catch (e) {
        if (isTransactionContentionError(e)) {
          txnReadAbortError = txnReadAbortError ?? e;
        }
        throw e;
      }
    },
  } as unknown as TxnGet;
  const isTxnReadAbort = (e: unknown) =>
    txnReadAbortError !== undefined && isTransactionContentionError(e);

  const logicResults: LogicResult[] = [];
  for (let i = 0; i < matchingLogics.length; i++) {
    const logic = matchingLogics[i];
    const result = await executeLogicWithMetrics(
      logic.name,
      () => logic.logicFn(trackedTxnGet, action, sharedMap),
      logic.version,
      isTxnReadAbort,
    );
    if (txnReadAbortError !== undefined) {
      // The logic swallowed the aborted read; the transaction is still dead.
      throw txnReadAbortError;
    }
    logicResults.push(result);
  }

  return {status: "done", logicResults};
};

export function resolveViewAndPatchLogicTriggers(
  docs: LogicResultDoc[],
  targetVersion: string,
): { docsForViewLogics: LogicResultDoc[]; pathsForPatchLogics: Set<string> } {
  const docsForViewLogics: LogicResultDoc[] = [];
  const pathsForPatchLogics: Set<string> = new Set();

  for (let doc of docs) {
    doc = transformLogicResultDocIfNeeded(doc);
    if (findMatchingViewLogics(doc, targetVersion)?.size) {
      docsForViewLogics.push(doc);
    }

    const {basePath} = getDestPropAndDestPropId(doc.dstPath);
    const {entity} = findMatchingDocPathRegex(basePath);
    if (entity && findMatchingPatchLogicsByEntity(entity, targetVersion).length > 0) {
      pathsForPatchLogics.add(doc.dstPath);
    }
  }

  return {docsForViewLogics, pathsForPatchLogics};
}

export async function distributeAndCascadeLogicResultDocs(
  docs: LogicResultDoc[],
  appVersion: string,
  targetVersion: string,
): Promise<{ distributedDocs: LogicResultDoc[]; docsForViewLogics: LogicResultDoc[]; pathsForPatchLogics: Set<string> }> {
  if (!docs || docs.length === 0) {
    return {distributedDocs: [], docsForViewLogics: [], pathsForPatchLogics: new Set()};
  }

  const submitFormLogicDocs = docs.filter((doc) => doc.action === "submit-form");
  for (const doc of submitFormLogicDocs) {
    await _mockable.distributeDoc(doc, appVersion);
  }

  const otherDocs = docs.filter((doc) => doc.action !== "submit-form");
  let distributedDocs: LogicResultDoc[] = [];
  let docsForViewLogics: LogicResultDoc[] = [];
  let pathsForPatchLogics: Set<string> = new Set();

  if (otherDocs.length > 0) {
    const dstPathLogicDocsMap = await _mockable.expandConsolidateAndGroupByDstPath(otherDocs);
    distributedDocs = await _mockable.distributeFnNonTransactional(dstPathLogicDocsMap, appVersion);

    const triggers = resolveViewAndPatchLogicTriggers(distributedDocs, targetVersion);
    docsForViewLogics = triggers.docsForViewLogics;
    pathsForPatchLogics = triggers.pathsForPatchLogics;

    if (docsForViewLogics.length > 0) {
      await _mockable.queueRunViewLogics(appVersion, targetVersion, docsForViewLogics);
    }
    for (const path of pathsForPatchLogics) {
      await _mockable.queueRunPatchLogics(targetVersion, path);
    }
  }

  return {distributedDocs, docsForViewLogics, pathsForPatchLogics};
}

export function groupDocsByTargetDocPath(docsByDstPath: Map<string, LogicResultDoc[]>, docPath: string) {
  const docsByDocPath = new Map<string, LogicResultDoc[]>();
  const otherDocsByDocPath = new Map<string, LogicResultDoc[]>();

  for (const [key, values] of docsByDstPath.entries()) {
    if (key.startsWith(docPath)) {
      docsByDocPath.set(key, values);
    } else {
      otherDocsByDocPath.set(key, values);
    }
  }

  return {docsByDocPath, otherDocsByDocPath};
}

export function getSecurityFn(entity: string, targetVersion: string): SecurityFn {
  return securityConfigs
    .filter((security) => {
      const isWithinTargetVersion = versionCompare(security.version, targetVersion) <= 0;

      return security.entity === entity &&
        isWithinTargetVersion;
    })
    .sort((a, b) => versionCompare(b.version, a.version))[0]
    ?.securityFn;
}

export const expandConsolidateAndGroupByDstPath = async (logicDocs: LogicResultDoc[]): Promise<Map<string, LogicResultDoc[]>> => {
  function warnOverwritingKeys(existing: any, incoming: any, type: string, dstPath: string) {
    for (const key in incoming) {
      if (existing && Object.prototype.hasOwnProperty.call(existing, key)) {
        console.warn(`Overwriting key "${key}" in ${type} for dstPath "${dstPath}"`);
      }
    }
  }

  function processMergeAndCreate(existingDocs: LogicResultDoc[], logicResultDoc: LogicResultDoc, dstPath: string) {
    let merged = false;
    for (const existingDoc of existingDocs) {
      if (existingDoc.action === "delete") {
        console.warn(`Action ${logicResultDoc.action} ignored because a "delete" for dstPath "${logicResultDoc.dstPath}" already exists`);
        merged = true;
        break;
      }
      if (existingDoc.action === "merge" || existingDoc.action === "create") {
        warnOverwritingKeys(existingDoc.doc, logicResultDoc.doc, "doc", dstPath);
        if (existingDoc.action === "merge" && logicResultDoc.action === "create") {
          console.info(`Existing doc Action "merge" for dstPath "${dstPath}" is being converted to "create"`);
          existingDoc.action = "create";
        }
        if (logicResultDoc.instructions) {
          if (!existingDoc.instructions) {
            existingDoc.instructions = logicResultDoc.instructions;
          } else {
            console.info(`merging multiple instructions for dstPath "${dstPath}"`);
            mergeInstructions(
              existingDoc.instructions as Instructions,
              logicResultDoc.instructions as Instructions
            );
          }
        }
        if (!existingDoc.doc) {
          existingDoc.doc = logicResultDoc.doc;
        } else {
          existingDoc.doc = {...existingDoc.doc, ...logicResultDoc.doc};
        }

        merged = true;
        break;
      }
    }
    if (!merged) {
      existingDocs.push({
        ...logicResultDoc,
        ...(logicResultDoc.instructions ? {instructions: logicResultDoc.instructions} : {}),
      });
    }
  }

  function processDelete(existingDocs: LogicResultDoc[], logicResultDoc: LogicResultDoc, dstPath: string) {
    for (let i = existingDocs.length-1; i >= 0; i--) {
      const existingDoc = existingDocs[i];
      if (existingDoc.action === "merge" || existingDoc.action === "delete") {
        console.warn(`Action ${existingDoc.action} for dstPath "${dstPath}" is being overwritten by action "delete"`);
        existingDocs.splice(i, 1);
      }
    }
    existingDocs.push(logicResultDoc);
  }

  async function convertCopyToMerge(doc: LogicResultDoc, data?: any) {
    const {
      srcPath,
      action,
    } = doc;

    if (action !== "copy" || !srcPath) {
      return;
    }

    const docData = data || (await db.doc(srcPath).get()).data();
    delete doc.srcPath;
    doc.doc = docData;
    doc.action = "merge";
  }

  const consolidated: Map<string, LogicResultDoc[]> = new Map();
  const copyCache: Map<string, any> = new Map();

  for (const doc of logicDocs) {
    if (doc.action === "copy" && doc.srcPath) {
      if (copyCache.has(doc.srcPath)) {
        await convertCopyToMerge(doc, copyCache.get(doc.srcPath));
      } else {
        await convertCopyToMerge(doc);
        copyCache.set(doc.srcPath || "", doc.doc);
      }
    }
    const {
      dstPath,
      action,
    } = doc;
    let existingDocs = consolidated.get(dstPath);
    if (!existingDocs) {
      existingDocs = [];
      consolidated.set(dstPath, existingDocs);
    }

    if (action === "merge" || action === "create") {
      processMergeAndCreate(existingDocs, doc, dstPath);
    } else if (action === "delete") {
      processDelete(existingDocs, doc, dstPath);
    } else if (action === "submit-form") {
      existingDocs.push(doc);
    }
  }

  // Clear logicDocs as they are now in consolidated
  logicDocs.length = 0;

  return consolidated;
};

export async function onDeleteFunction(event: FirestoreEvent<QueryDocumentSnapshot | undefined, {deleteFuncId: string}>) {
  const data = event.data;
  if (!data) {
    console.error("Data should not be null");
    return;
  }
  const {name} = data.data();
  if (!name) {
    console.error("name should not be null");
    return;
  }
  return deleteFunction(projectConfig.projectId, name);
}

/**
 * The flat internal collection that stores one status doc per
 * (collectionPath, patchType, backFillPatchName) group-patch run.
 */
export const GROUP_PATCHES_COLLECTION = "@emberflow/internal/group-patches";

/**
 * Operator-driven restart. Locates every group-patch status doc for the given
 * `patchType` + `backFillPatchName` (via a field query -- no doc-id parsing) and
 * stamps them to "reset", clearing the previous error/count/cursor. The normal
 * (no-force) `queueGroupPatch` flow then restarts each matching collection from
 * scratch, while every anti-runaway guard (circuit breaker, cursor hard-stop)
 * stays intact.
 *
 * @param {GroupPatchType} patchType The patch type to match (`"back-fill"` or `"patch-logics"`).
 * @param {string} [backFillPatchName] The back-fill patch name to match (matched against `null` when omitted).
 * @return {Promise<number>} The number of status docs that were reset.
 */
export async function resetGroupPatchStatuses(
  patchType: GroupPatchType,
  backFillPatchName?: string,
): Promise<number> {
  const snap = await db.collection(GROUP_PATCHES_COLLECTION)
    .where("patchType", "==", patchType)
    .where("backFillPatchName", "==", backFillPatchName ?? null)
    .get();
  if (snap.empty) {
    console.info(
      `[backfill-patch-emberflow] resetGroupPatchStatuses: no status docs found to reset for patchType="${patchType}", backFillPatchName="${backFillPatchName ?? null}".`
    );
    return 0;
  }
  const batch = db.batch();
  for (const statusDoc of snap.docs) {
    batch.set(statusDoc.ref, {
      status: "reset",
      error: null,
      count: 0,
      lastPatchedId: null,
      updatedAt: admin.firestore.Timestamp.now(),
    }, {merge: true});
  }
  await batch.commit();
  console.info(
    `[backfill-patch-emberflow] resetGroupPatchStatuses: stamped ${snap.size} status doc(s) to "reset" for patchType="${patchType}", backFillPatchName="${backFillPatchName ?? null}".`
  );
  return snap.size;
}

export async function onGroupPatchRequest(
  event: FirestoreEvent<QueryDocumentSnapshot | undefined, {requestId: string}>
) {
  const data = event.data;
  if (!data) {
    console.error("Data should not be null");
    return;
  }
  const {path, patchType, backFillPatchName, appVersion, resetStatus} = data.data();
  if (!path) {
    console.error("path should not be null");
    return;
  }
  if (patchType !== "back-fill" && patchType !== "patch-logics") {
    console.error(`Invalid patchType "${patchType}". Must be "back-fill" or "patch-logics"`);
    return;
  }
  await data.ref.update({status: "received", receivedAt: admin.firestore.Timestamp.now()});
  // Operator restart option: when requested, reset all status docs for this
  // patch first so the (settled) run can start over from scratch. The request
  // doc may carry the flag as a real boolean (true) or as the string "true"
  // (e.g. written from a console/HTTP form), so accept both.
  const shouldResetStatus = resetStatus === true || resetStatus === "true";
  if (shouldResetStatus) {
    await resetGroupPatchStatuses(patchType, backFillPatchName);
  }
  return queueGroupPatch({
    path,
    patchType,
    backFillPatchName,
    appVersion,
  });
}

async function getFunctionLocation(projectId: string, functionName: string): Promise<string | undefined> {
  const client = new CloudFunctionsServiceClient();

  const [functionsResponse] = await client.listFunctions({
    parent: `projects/${projectId}/locations/-`,
  });

  const targetFunction = functionsResponse.find((fn) => fn.name === functionName);

  if (targetFunction && targetFunction.name) {
    const locationParts = targetFunction.name.split("/");
    return locationParts[3];
  }

  return undefined;
}

async function deleteFunction(projectId: string, functionName: string): Promise<void> {
  const location = await getFunctionLocation(projectId, functionName);

  if (location) {
    const client = new CloudFunctionsServiceClient();
    const name = `projects/${projectId}/locations/${location}/functions/${functionName}`;
    await client.deleteFunction({name});
    console.log(`Function '${functionName}' in location '${location}' deleted successfully.`);
  } else {
    console.log(`Function '${functionName}' not found or location not available.`);
  }
}

export async function createMetricLogicDoc(logicName: string) {
  const metricsRef = db.doc(`@metrics/${logicName}`);
  if (!await _pathMockable.doesPathExists(metricsRef.path)) {
    await metricsRef.set({
      totalExecTime: 0,
      totalExecCount: 0,
    }, {merge: true});
  }
}

export function convertLogicResultsToMetricExecutions(
  logicResults: LogicResult[]
): MetricExecution[] {
  return logicResults.map(({name, execTime}) =>
    ({name, execTime} as MetricExecution)
  );
}

async function saveMetricExecution(metricExecutions: MetricExecution[]) {
  const metricsRef = db.collection("@metrics");
  for (const metricExecution of metricExecutions) {
    const {name, execTime} = metricExecution;
    if (!execTime) {
      console.warn(`No execTime found for logic ${name}`);
      continue;
    }
    if (execTime > 100) {
      console.warn(`${name} took ${execTime}ms to execute`);
    }

    const logicRef = metricsRef.doc(name);
    await queueInstructions(logicRef.path, {
      totalExecTime: `+${execTime}`,
      totalExecCount: "++",
    });

    const execRef = logicRef.collection("executions").doc();
    await execRef.set({
      execDate: admin.firestore.Timestamp.now(),
      execTime,
    }, {merge: true});
  }
}

export async function createMetricComputation(_event: ScheduledEvent) {
  console.info("Creating metric computation");
  const metricsSnapshot = await db.collection("@metrics").get();
  for (const metricDoc of metricsSnapshot.docs) {
    const query = metricDoc.ref.collection("executions")
      .where("execDate", ">=", new Date(Date.now() - 1000 * 60 * 60));

    let maxExecTime = -Infinity;
    let minExecTime = Infinity;
    let totalExecTime = 0;
    let execCount = 0;

    await new Promise<void>((resolve, reject) => {
      query.stream()
        .on("data", (doc) => {
          const execTime = doc.data().execTime;
          if (typeof execTime === "number") {
            maxExecTime = Math.max(maxExecTime, execTime);
            minExecTime = Math.min(minExecTime, execTime);
            totalExecTime += execTime;
            execCount++;
          }
        })
        .on("end", () => resolve())
        .on("error", (err) => reject(err));
    });

    if (execCount === 0) {
      console.info(`No executions found for ${metricDoc.id}`);
      continue;
    }

    const avgExecTime = totalExecTime / execCount;
    const jitterTime = maxExecTime - minExecTime;

    const execRef = metricDoc.ref.collection("computations").doc();
    await execRef.set({
      createdAt: admin.firestore.Timestamp.now(),
      maxExecTime,
      minExecTime,
      totalExecTime,
      execCount,
      avgExecTime,
      jitterTime,
    }, {merge: true});
  }
}

export async function distributeFnTransactional(
  txn: Transaction,
  logicResults: LogicResult[],
  appVersion: string,
): Promise<LogicResultDoc[]> {
  const distributedLogicResultDocs: LogicResultDoc[] = [];

  const transactionalResults = logicResults.filter((result) => result.transactional);
  if (transactionalResults.length === 0) {
    console.info("No transactional logic results to distribute");
    return distributedLogicResultDocs;
  }
  // We always distribute transactional results first
  const transactionalDstPathLogicDocsMap = await expandConsolidateAndGroupByDstPath(
    transactionalResults.flatMap((result) => result.documents)
  );
  await fillDeleteDocs([...transactionalDstPathLogicDocsMap.values()].flat(), appVersion);
  // Write to firestore in one transaction
  for (const [_, logicDocs] of transactionalDstPathLogicDocsMap) {
    for (const logicDoc of logicDocs) {
      distributedLogicResultDocs.push(logicDoc);
      await distributeDoc(logicDoc, appVersion, undefined, txn);
    }
  }

  return distributedLogicResultDocs;
}

/**
 * Built-in, version-free bulk back-fill that restores the original ancestor-ids
 * patching behavior. Runs `addAncestorIds` per doc and commits all updates in a
 * single `db.batch()`, only updating keys that are currently undefined.
 */
export const ancestorIdsPatchConfig: BackFillPatchConfig = {
  name: "ancestor-ids",
  patchFn: async (_collectionPath: string, docs: FirebaseFirestore.QueryDocumentSnapshot[]) => {
    const currentBatch = db.batch();
    let count = 0;

    for (const doc of docs) {
      const data = doc.data();
      const updatedData: any = {};
      const fullPath = doc.ref.path.startsWith("/") ? doc.ref.path : `/${doc.ref.path}`;
      addAncestorIds(fullPath, updatedData);

      const keysToUpdate = Object.keys(updatedData).filter((key) => data[key] === undefined);
      if (keysToUpdate.length > 0) {
        const patchData: any = {};
        keysToUpdate.forEach((key) => patchData[key] = updatedData[key]);
        currentBatch.update(doc.ref, patchData);
        count++;
      }
    }

    if (count > 0) {
      await currentBatch.commit();
    }
  },
};

export interface PatchGroupDocsParams {
  collectionPath: string;
  patchType: GroupPatchType;
  backFillPatchName?: string;
  appVersion?: string;
  lastPatchedId?: string;
  /**
   * How many times this patch chain has already rescheduled itself. The engine
   * increments it on every reschedule and trips a circuit breaker once it
   * reaches {@link MAX_GROUP_PATCH_ITERATIONS}, aborting a runaway backfill.
   */
  iteration?: number;
}

/**
 * Internal engine logic for patching a collection page-by-page. Exported for background worker.
 * @param {PatchGroupDocsParams} params The collection path, patch type, and cursor.
 */
export async function patchGroupDocs(params: PatchGroupDocsParams) {
  const {collectionPath, patchType, backFillPatchName, appVersion, lastPatchedId} = params;
  const iteration = params.iteration ?? 0;
  const patchStatusPath = getGroupPatchStatusPath(collectionPath, patchType, backFillPatchName);
  const patchStatusRef = db.doc(patchStatusPath);
  const patchStatusDoc = await patchStatusRef.get();
  const patchStatusData = patchStatusDoc.data();

  // Circuit breaker: a healthy backfill terminates when a page comes back empty.
  // If a chain keeps rescheduling itself past this cap it is almost certainly a
  // runaway, so we abort here (mark "error", no reschedule) instead of letting it
  // keep invoking functions and rewriting docs indefinitely.
  const maxIterations = _mockable.getMaxGroupPatchIterations();
  if (iteration >= maxIterations) {
    const breakerError = `Circuit breaker tripped for ${collectionPath}: reached max ${maxIterations} patch iterations without completing (possible runaway backfill).`;
    console.error(`[backfill-patch-emberflow] patchGroupDocs: ${breakerError} Aborting (no reschedule).`);
    await patchStatusRef.set({
      status: "error",
      patchType,
      backFillPatchName: backFillPatchName ?? null,
      error: breakerError,
      updatedAt: admin.firestore.Timestamp.now(),
    }, {merge: true});
    return;
  }

  // A settled "completed" collection is never re-patched here. To restart it an
  // operator stamps the status doc to "reset" (see onGroupPatchRequest), which is
  // handled below.
  if (patchStatusData?.status === "completed") {
    return;
  }

  // Handle "reset" status by starting from scratch (cursor + count cleared).
  const restartFromScratch = patchStatusData?.status === "reset";
  const effectiveLastId = restartFromScratch ? undefined : lastPatchedId;

  console.info(`[GroupPatch] Patching docs for collection: ${collectionPath}${effectiveLastId ? ` starting from ${effectiveLastId}` : ""}`);

  let query = db.collection(collectionPath).orderBy(admin.firestore.FieldPath.documentId());
  if (effectiveLastId) {
    query = query.startAfter(effectiveLastId);
  }

  const docsSnapshot = await query.limit(500).get();
  if (docsSnapshot.empty) {
    await patchStatusRef.set({
      status: "completed",
      patchType,
      backFillPatchName: backFillPatchName ?? null,
      patchedAt: admin.firestore.Timestamp.now(),
      collectionPath,
    }, {merge: true});
    console.info(`[GroupPatch] Completed patching for collection: ${collectionPath}`);
    return;
  }

  const lastId = docsSnapshot.docs[docsSnapshot.docs.length - 1].id;
  // Hard stop for a guaranteed runaway loop: if the cursor does not advance
  // between batches (the page ends on the very id we started after), rescheduling
  // would re-query the exact same page forever. Abort instead of re-processing it.
  if (effectiveLastId && effectiveLastId === lastId) {
    const cursorError = `Cursor did not advance past "${lastId}" for ${collectionPath}; aborting to prevent a runaway backfill.`;
    console.error(`[backfill-patch-emberflow] patchGroupDocs: ${cursorError} (no reschedule).`);
    await patchStatusRef.set({
      status: "error",
      patchType,
      backFillPatchName: backFillPatchName ?? null,
      error: cursorError,
      updatedAt: admin.firestore.Timestamp.now(),
    }, {merge: true});
    return;
  }

  try {
    if (patchType === "patch-logics") {
      if (!appVersion) {
        throw new Error(`Missing appVersion for patch-logics on collection: ${collectionPath}`);
      }
      for (const doc of docsSnapshot.docs) {
        const fullPath = doc.ref.path.startsWith("/") ? doc.ref.path : `/${doc.ref.path}`;
        await runPatchLogics(appVersion, fullPath);
      }
    } else if (patchType === "back-fill") {
      const config = _mockable.getOneTimePatchConfigs().find((c) => c.name === backFillPatchName);
      if (!config) {
        throw new Error(`Unresolved back-fill patch "${backFillPatchName}" for collection: ${collectionPath}`);
      }
      await config.patchFn(collectionPath, docsSnapshot.docs);
    } else {
      throw new Error(`Unknown patchType "${patchType}" for collection: ${collectionPath}`);
    }

    const totalPatched = (restartFromScratch ? 0 : (patchStatusData?.count || 0)) + docsSnapshot.docs.length;
    await patchStatusRef.set({
      status: "running",
      patchType,
      backFillPatchName: backFillPatchName ?? null,
      lastPatchedId: lastId,
      collectionPath,
      count: totalPatched,
      updatedAt: admin.firestore.Timestamp.now(),
    }, {merge: true});

    console.info(`[GroupPatch] Batch Complete: Patched ${docsSnapshot.docs.length} docs for collection: ${collectionPath}. Total patched so far: ${totalPatched}. Rescheduling next batch...`);

    // Reschedule for next batch, carrying the incremented iteration counter so
    // the circuit breaker can eventually stop a chain that never completes.
    const nextIteration = iteration + 1;
    console.info(
      `[backfill-patch-emberflow] patchGroupDocs: RESCHEDULING next batch for ${collectionPath} with lastPatchedId=${lastId}, iteration=${nextIteration}.`
    );
    await queueGroupPatch({path: collectionPath, patchType, backFillPatchName, appVersion, lastPatchedId: lastId, iteration: nextIteration});
  } catch (error) {
    console.error(`[GroupPatch] Error in patchGroupDocs for ${collectionPath}:`, error);
    // On error, we set status to error and store the error message
    await patchStatusRef.set({
      status: "error",
      patchType,
      backFillPatchName: backFillPatchName ?? null,
      error: error instanceof Error ? error.message : String(error),
      updatedAt: admin.firestore.Timestamp.now(),
    }, {merge: true});

    // We can also retry by re-queuing the same batch after a delay if needed,
    // but for now let's just mark it as error so it can be monitored.
    // Given it's a PubSub worker, we could also throw to trigger PubSub retry if configured.
    throw error;
  }
}


