import {db, docPaths, docPathsRegex, projectConfig, viewDefinitions, VIEW_LOGICS_TOPIC, VIEW_LOGICS_TOPIC_NAME} from "../index";
import * as admin from "firebase-admin";
import {CloudEvent} from "firebase-functions/lib/v2/core";
import type {MessagePublishedData} from "firebase-functions/v2/pubsub";
import {
  _mockable,
  convertLogicResultsToMetricExecutions,
  distributeFnNonTransactional,
  executeLogicWithMetrics,
  expandConsolidateAndGroupByDstPath,
} from "../index-utils";
import {pubsubUtils} from "../utils/pubsub";
import {runWithConcurrency} from "../utils/concurrency";
import {queueInstructions} from "../utils/distribution";
import {logMemoryUsage, reviveDateAndTimestamp} from "../utils/misc";
import {chunkQuery} from "../utils/query";
import {
  LogicResult,
  LogicResultDoc,
  MetricExecution,
  ViewDefinition,
  ViewLogicConfig,
  ViewLogicFn,
} from "../types";
import {
  _mockable as pathsMockable,
  findMatchingDocPathRegex,
  getDestPropAndDestPropId,
  getParentPath,
} from "../utils/paths";
import {versionCompare} from "./patch-logics";

function formViewDocId(viewDstPath: string) {
  let viewDocId = viewDstPath.replace(/[/#]/g, "+");
  if (viewDocId.startsWith("+")) {
    viewDocId = viewDocId.slice(1);
  }
  return viewDocId;
}

function formAtViewsPath(viewDstPath: string, srcPath: string) {
  const viewDocId = formViewDocId(viewDstPath);
  return `${srcPath}/@views/${viewDocId}`;
}

/*
 * Builds the LogicResultDoc(s) that materialize an `@views` document linking a view
 * destination (viewDstPath) back to its source document (srcPath), plus the array-map
 * bookkeeping instruction when the destination is an array-map property.
 *
 * This is the single source of truth for the shape of a "view created" `@views` document and is
 * shared between the automatic view-creation path (createViewLogicFn) and the manual
 * back-fill utility (createViewDoc).
 */
function buildViewCreatedLogicDocs(
  srcPath: string,
  viewDstPath: string,
  srcProps: string[],
  destEntity: string,
): LogicResultDoc[] {
  const logicResultDocs: LogicResultDoc[] = [];

  const srcAtViewsPath = formAtViewsPath(viewDstPath, srcPath);
  const {
    destProp: viewDestProp,
    destPropId: viewDestPropId,
    isArrayMap: viewIsArrayMap,
    basePath: viewBasePath,
  } = getDestPropAndDestPropId(viewDstPath);

  logicResultDocs.push({
    action: "merge",
    dstPath: srcAtViewsPath,
    doc: {
      path: viewDstPath,
      srcProps: [...srcProps].sort(),
      destEntity,
      ...(viewDestProp ? {destProp: viewDestProp} : {}),
    },
  });

  if (viewDestProp && viewIsArrayMap) {
    logicResultDocs.push({
      action: "merge",
      dstPath: viewBasePath,
      instructions: {
        [`@${viewDestProp}`]: `arr(+${viewDestPropId})`,
      },
      skipRunViewLogics: true,
    });
  }

  return logicResultDocs;
}

export function createViewLogicFn(viewDefinition: ViewDefinition): ViewLogicFn[] {
  const {
    srcEntity: defSrcEntity,
    srcProps: defSrcProps,
    destEntity: defDestEntity,
    destProp: defDestProp,
    options: defOptions,
  } = viewDefinition;
  const {syncCreate = false} = defOptions || {};

  const logicName = `${defDestEntity}${defDestProp ? `#${defDestProp.name}` : ""}`;

  function createLogicDocsWhenViewIsCreated(srcPath: string, viewDstPath: string) {
    return buildViewCreatedLogicDocs(srcPath, viewDstPath, defSrcProps, defDestEntity);
  }

  function createLogicDocsWhenViewIsDeleted(srcPath: string, viewDstPath: string) {
    const {
      destProp: viewDestProp,
      destPropId: viewDestPropId,
      isArrayMap: viewIsArrayMap,
      basePath: viewBasePath,
    } = getDestPropAndDestPropId(viewDstPath);

    const srcAtViewsPath = formAtViewsPath(viewDstPath, srcPath);
    const logicResultDocs: LogicResultDoc[] = [];

    logicResultDocs.push({
      action: "delete",
      dstPath: srcAtViewsPath,
    });

    if (viewDestProp && viewIsArrayMap) {
      logicResultDocs.push({
        action: "merge",
        dstPath: viewBasePath,
        instructions: {
          [`@${viewDestProp}`]: `arr(-${viewDestPropId})`,
        },
      });
    }

    return logicResultDocs;
  }

  const srcToDstLogicFn: ViewLogicFn = async (logicResultDoc, targetVersion, appVersion, lastProcessedId) => {
    const {
      doc: srcDoc,
      instructions: srcInstructions,
      dstPath: srcPath,
      action: srcAction,
    } = logicResultDoc;

    async function syncDeleteToViewsDstPath() {
      const documents: LogicResultDoc[] = [];
      // A map view (doc#prop) can have been given another source since this link
      // was made. Its value then belongs to that source and has to stay.
      const mapViewRefs = new Map<string, admin.firestore.DocumentReference>();
      for (const atViewsDoc of atViewsDocs) {
        const {basePath, destProp, destPropId} = getDestPropAndDestPropId(atViewsDoc.data().path);
        if (destProp && !destPropId) mapViewRefs.set(basePath, db.doc(basePath));
      }
      const mapViewSnaps = mapViewRefs.size > 0 ? await db.getAll(...mapViewRefs.values()) : [];
      const mapViewDocs = new Map([...mapViewRefs.keys()].map((basePath, i) => [basePath, mapViewSnaps[i]?.data()]));
      const sourceDocId = srcPath.split("/").pop();

      while (atViewsDocs.length > 0) {
        const viewDstPathDoc = atViewsDocs.shift()!;
        const viewDstPath = viewDstPathDoc.data().path;
        const {basePath, destProp, destPropId} = getDestPropAndDestPropId(viewDstPath);
        const currentSourceId = destProp && !destPropId ? mapViewDocs.get(basePath)?.[destProp]?.["@id"] : undefined;
        const isStaleLink = currentSourceId !== undefined && currentSourceId !== sourceDocId;
        documents.push({
          action: "delete",
          dstPath: isStaleLink ? viewDstPathDoc.ref.path : viewDstPath,
        });
      }
      return {
        name: `${logicName} ViewLogic`,
        status: "finished",
        documents,
      } as LogicResult;
    }

    async function syncMergeToViewsDstPath() {
      const now = admin.firestore.Timestamp.now();
      const viewDoc: Record<string, any> = {
        "@updatedByViewDefinitionAt": now,
      };
      const viewInstructions: Record<string, string> = {};
      const srcPropsToCopy = [...defSrcProps, "@dataVersion"];

      const srcDocKeys = Object.keys(srcDoc || {});
      const srcInstructionsKeys = Object.keys(srcInstructions || {});

      for (const srcProp of srcPropsToCopy) {
        if (srcDoc?.[srcProp] !== undefined) {
          viewDoc[srcProp] = srcDoc[srcProp];
        }

        if (srcInstructions?.[srcProp]) {
          viewInstructions[srcProp] = srcInstructions[srcProp];
        }
      }

      // Check for dot-notation keys and log them
      for (const key of srcDocKeys) {
        if (key.includes(".")) {
          console.debug(`Dot-notation key detected in srcDoc: ${key}`);
        }
      }
      for (const key of srcInstructionsKeys) {
        if (key.includes(".")) {
          console.debug(`Dot-notation key detected in srcInstructions: ${key}`);
        }
      }

      const viewLogicResultDocs: LogicResultDoc[] = [];
      const viewBasePaths = atViewsDocs.map((atViewsDoc) => {
        const viewDstPath = atViewsDoc.data().path;
        const {basePath} = getDestPropAndDestPropId(viewDstPath);
        return db.doc(basePath);
      });

      const viewDocSnaps = viewBasePaths.length > 0 ? await db.getAll(...viewBasePaths) : [];

      for (let i = 0; i < atViewsDocs.length; i++) {
        const atViewsDoc = atViewsDocs[i];
        const viewDocSnap = viewDocSnaps[i];
        const viewDstPath = atViewsDoc.data().path;
        const {destProp: viewDestProp, destPropId: viewDestPropId} = getDestPropAndDestPropId(viewDstPath);

        // If the doc doesn't exist, delete dstPath and skip creating logicDoc
        if (!viewDocSnap.exists) {
          viewLogicResultDocs.push({
            action: "delete",
            dstPath: atViewsDoc.ref.path,
          });
          continue;
        }

        if (viewDestProp) {
          const viewDocData = viewDocSnap.data();
          // If has destPropId but destPropId doesn't exist, delete dstPath and skip creating logicDoc
          if (viewDestPropId && !viewDocData?.[viewDestProp]?.[viewDestPropId]) {
            viewLogicResultDocs.push({
              action: "delete",
              dstPath: atViewsDoc.ref.path,
            });
            continue;
          }

          // If destProp only and doesn't exist, delete dstPath and skip creating logicDoc
          const viewObj = viewDocData?.[viewDestProp];
          const {"@id": viewObjId} = viewObj || {};
          const sourceDocId = atViewsDoc.ref.parent.parent?.id;
          if (!viewObj || viewObjId && sourceDocId && viewObjId !== sourceDocId) {
            viewLogicResultDocs.push({
              action: "delete",
              dstPath: atViewsDoc.ref.path,
            });
            continue;
          }
        }

        viewLogicResultDocs.push({
          action: "merge",
          dstPath: viewDstPath,
          doc: viewDoc,
          instructions: viewInstructions,
        });
      }

      // Clear atViewsDocs and viewDocSnaps to free up memory
      atViewsDocs.length = 0;
      viewDocSnaps.length = 0;

      return {
        name: `${logicName} ViewLogic`,
        status: "finished",
        documents: viewLogicResultDocs,
      } as LogicResult;
    }

    async function syncAtViewsSrcPropsIfDifferentFromViewDefinition() {
      const batch = _mockable.getBatchUtil();
      let hasUpdates = false;
      const defSortedSrcProps = [...defSrcProps].sort();
      for (const atViewsDoc of atViewsDocs) {
        const {srcProps: atViewSrcProps} = atViewsDoc.data();
        const atViewPath = atViewsDoc.ref.path;

        if (atViewSrcProps.join(",") === defSortedSrcProps.join(",")) {
          continue;
        }

        await batch.update(db.doc(atViewPath), {srcProps: defSortedSrcProps});
        hasUpdates = true;
      }

      if (hasUpdates) {
        await batch.commit();
      }
    }

    async function syncCreateToDstPaths() {
      const viewLogicResultDocs: LogicResultDoc[] = [];
      const logicResult: LogicResult = {
        name: `${logicName} ViewLogic`,
        status: "finished",
        documents: viewLogicResultDocs,
      };

      const srcParentPath = getParentPath(srcPath);

      const collectionRef = db.collection("@syncCreateViews")
        .where("srcPath", "==", srcParentPath);
      const syncCreateViewSnapshot = await collectionRef.get();
      const syncCreateViewDocs = syncCreateViewSnapshot.docs;

      const docId = srcPath.split("/").pop();
      if (!docId) {
        console.error("docId could not be determined from srcPath", srcPath);
        return {
          name: `${logicName} ViewLogic`,
          status: "error",
          message: "docId could not be determined from srcPath",
          documents: [],
        } as LogicResult;
      }

      for (const syncCreateViewDoc of syncCreateViewDocs) {
        const syncCreateViewData = syncCreateViewDoc.data();
        const {destEntity: viewDestEntity, destProp: syncDestPropName, dstPath: viewBaseDstPath} = syncCreateViewData;

        // Skip if this sync configuration doesn't belong to the current view logic definition
        if (viewDestEntity !== defDestEntity) continue;
        if ((defDestProp?.name || null) !== (syncDestPropName || null)) continue;

        const {destProp: viewDestProp} = getDestPropAndDestPropId(viewBaseDstPath);
        const viewDstPath = viewDestProp ? `${viewBaseDstPath}[${docId}]` : `${viewBaseDstPath}/${docId}`;

        viewLogicResultDocs.push({
          action: "merge",
          dstPath: viewDstPath,
          doc: srcDoc,
        }, ...createLogicDocsWhenViewIsCreated(srcPath, viewDstPath));
      }

      return logicResult;
    }

    if (srcAction === "create" && syncCreate) {
      return syncCreateToDstPaths();
    }

    const atViewsDocs: admin.firestore.QueryDocumentSnapshot[] = [];
    const limitPerBatch = 50;

    let baseQuery = db.doc(srcPath)
      .collection("@views")
      .where("destEntity", "==", defDestEntity);
    if (defDestProp) {
      baseQuery = baseQuery.where("destProp", "==", defDestProp.name);
    }

    const lastDocSnap = lastProcessedId ? await db.doc(`${srcPath}/@views/${lastProcessedId}`).get() : null;

    async function getDocs(query: admin.firestore.Query) {
      let q = query.limit(limitPerBatch);
      if (lastDocSnap?.exists) {
        q = q.startAfter(lastDocSnap);
      }
      return (await q.get()).docs;
    }

    if (srcAction === "delete") {
      atViewsDocs.push(...await getDocs(baseQuery));
    } else {
      const modifiedFields = [
        ...Object.keys(srcDoc || {}),
        ...Object.keys(srcInstructions || {}),
      ];

      atViewsDocs.push(...await chunkQuery(baseQuery, "srcProps", "array-contains-any", modifiedFields, limitPerBatch, lastDocSnap as any));
    }

    if (atViewsDocs.length >= limitPerBatch) {
      const newLastProcessedId = atViewsDocs[atViewsDocs.length - 1].id;
      await exports.queueRunViewLogics(targetVersion, appVersion, [logicResultDoc], newLastProcessedId);
    }

    await syncAtViewsSrcPropsIfDifferentFromViewDefinition();

    if (srcAction === "delete") {
      return syncDeleteToViewsDstPath();
    } else {
      return syncMergeToViewsDstPath();
    }
  };

  const dstToSrcLogicFn: ViewLogicFn = async (logicResultDoc) => {
    const logicResult: LogicResult = {
      name: `${logicName} Dst-to-Src`,
      status: "finished",
      documents: [],
    };
    const {
      dstPath: viewDstPath,
      action: viewAction,
      doc: viewDoc,
    } = logicResultDoc;

    const {destProp: pathDestProp, destPropId} = getDestPropAndDestPropId(viewDstPath);

    // Resolves the Firestore source document path from destination document data and path placeholders.
    // Accepts optional custom source doc ID, item document data, and view destination path for embedded propViews.
    function formSrcPath(customSrcDocId?: string, itemDoc?: any, customViewDstPath?: string) {
      const targetSrcDocId = customSrcDocId || srcDocId;
      const targetViewDstPath = customViewDstPath || viewDstPath;
      const targetItemDoc = itemDoc || viewDoc;

      const srcDocPath = docPaths[defSrcEntity];
      let srcPathParent = srcDocPath.split("/").slice(0, -1).join("/");

      const destDocPath = docPaths[defDestEntity];
      const destDocPathRegex = docPathsRegex[defDestEntity];
      const destDocPathMatches = targetViewDstPath.split("#")[0].match(destDocPathRegex);

      // let's create a map of the placeholders with their matching values from dstPath
      const dstPathKeyValuesMap: Record<string, string> = {};
      if (destDocPathMatches) {
        const destDocPathKeys = destDocPath.match(/{([^}]+)}/g);
        if (destDocPathKeys) {
          for (let i = 0; i < destDocPathKeys.length; i++) {
            const key = destDocPathKeys[i].replace(/[{}]/g, "");
            dstPathKeyValuesMap[key] = destDocPathMatches[i + 1];
          }
        }
      }

      const srcDocPathKeys = srcDocPath.match(/{([^}]+)}/g);
      if (srcDocPathKeys) {
        for (const srcDocPathKey of srcDocPathKeys) {
          const key = srcDocPathKey.replace(/[{}]/g, "");
          const value = targetItemDoc?.[key] || viewDoc?.[key] || dstPathKeyValuesMap[key];
          if (value) {
            srcPathParent = srcPathParent.replace(srcDocPathKey, value);
          }
        }
      }
      return `${srcPathParent}/${targetSrcDocId}`;
    }

    // Handle document-level deletion when the entity has embedded propView definitions.
    // If the whole document is deleted (action === "delete" and no specific #destProp is in viewDstPath),
    // extract each embedded propView entry to clean up its corresponding @views record in the source doc.
    if (viewAction === "delete" && defDestProp && !pathDestProp) {
      const propVal = viewDoc?.[defDestProp.name] as Record<string, any> | undefined;
      if (!propVal || typeof propVal !== "object") {
        return logicResult;
      }

      // Single map propView (e.g., createdBy: { @id: "user123", name: "Alice" })
      if (defDestProp.type === "map") {
        const propSrcDocId = propVal["@id"] || propVal["id"];
        if (propSrcDocId) {
          const propViewDstPath = `${viewDstPath}#${defDestProp.name}`;
          const srcPath = formSrcPath(propSrcDocId, propVal, propViewDstPath);
          if (!srcPath.includes("{")) {
            const srcAtViewsPath = formAtViewsPath(propViewDstPath, srcPath);
            logicResult.documents.push({
              action: "delete",
              dstPath: srcAtViewsPath,
            });
          }
        }
      } else if (defDestProp.type === "array-map") {
        // Multi-entry array-map propView (e.g., followers: { userA: { @id: "userA" }, userB: { @id: "userB" } })
        for (const [key, itemVal] of Object.entries(propVal)) {
          const itemDoc = (typeof itemVal === "object" && itemVal !== null) ? itemVal as Record<string, any> : {};
          const propSrcDocId = itemDoc["@id"] || itemDoc["id"] || key;
          if (propSrcDocId) {
            const propViewDstPath = `${viewDstPath}#${defDestProp.name}[${key}]`;
            const srcPath = formSrcPath(propSrcDocId, itemDoc, propViewDstPath);
            if (!srcPath.includes("{")) {
              const srcAtViewsPath = formAtViewsPath(propViewDstPath, srcPath);
              logicResult.documents.push({
                action: "delete",
                dstPath: srcAtViewsPath,
              });
            }
          }
        }
      }

      return logicResult;
    }

    // For a map view (doc#prop) the path only holds the destination's id. Using
    // that as the source's id would write to an unrelated or missing document.
    const isMapView = pathDestProp && !destPropId;
    const srcDocId = viewDoc?.["@id"] || destPropId || (isMapView ? undefined : viewDstPath.split("/").pop());

    if (!srcDocId && viewAction === "delete") {
      console.warn(`Skipped the @views clean-up of ${viewDstPath}: its source is unknown`);
      return logicResult;
    }

    if (!srcDocId) {
      console.error("Document does not have an @id attribute and srcDocId could not be determined from dstPath");
      logicResult.status = "error";
      logicResult.message = "Document does not have an @id attribute and srcDocId could not be determined from dstPath";
      return logicResult;
    }

    const srcPath = formSrcPath(srcDocId, viewDoc, viewDstPath);
    if (srcPath.includes("{")) {
      console.error("srcPath should not have a placeholder");
      logicResult.status = "error";
      logicResult.message = "srcPath should not have a placeholder";
      return logicResult;
    }

    if (viewAction === "delete") {
      logicResult.documents.push(
        ...createLogicDocsWhenViewIsDeleted(srcPath, viewDstPath)
      );
      return logicResult;
    }

    async function rememberForSyncCreate() {
      const srcParentPath = getParentPath(srcPath);
      const dstParentPath = getParentPath(viewDstPath);

      const dstParentPathParts = dstParentPath.split(/[/#]/).filter(Boolean);
      const isDstParentPathPartsEven = dstParentPathParts.length % 2 === 0;
      if (isDstParentPathPartsEven) {
        console.error(`invalid syncCreate dstPath, ${viewDstPath}`);
        return;
      }

      const docId = formViewDocId(dstParentPath);
      const syncCreateDocPath = `@syncCreateViews/${docId}`;
      const isAlreadyCreated = await pathsMockable.doesPathExists(syncCreateDocPath);

      if (!isAlreadyCreated) {
        logicResult.documents.push({
          action: "merge",
          dstPath: syncCreateDocPath,
          doc: {
            destEntity: defDestEntity,
            dstPath: dstParentPath,
            srcPath: srcParentPath,
          },
        });
      } else {
        console.info(`${syncCreateDocPath} already exists — skipping creation.`);
      }
      return;
    }

    logicResult.documents.push(
      ...createLogicDocsWhenViewIsCreated(srcPath, viewDstPath)
    );

    if (syncCreate) {
      await rememberForSyncCreate();
    }

    return logicResult;
  };

  return [srcToDstLogicFn, dstToSrcLogicFn];
}

export type ViewLogicsPublishError = Error & {failedDstPaths?: string[]};

function getViewLogicsPublishConcurrency(): number {
  const configured = projectConfig?.viewLogicsPublishConcurrency ?? 50;
  const num = Number.isNaN(configured) ? 1 : Math.floor(configured);
  return Math.max(1, Math.min(500, num));
}

async function fillDeleteDoc(logicResultDoc: LogicResultDoc, basePath: string) {
  const dstDocRef = db.doc(basePath);
  const data = (await dstDocRef.get()).data() || {};
  const {destProp, destPropId} = getDestPropAndDestPropId(logicResultDoc.dstPath);
  if (destProp) {
    if (destPropId) {
      logicResultDoc.doc = data[destProp]?.[destPropId] || {};
    } else {
      logicResultDoc.doc = data[destProp] || {};
    }
  } else {
    logicResultDoc.doc = data;
  }
}

/**
 * Keeps what a delete is about to remove, so that view logics can still find the
 * source of a removed view. Call it before the documents are written.
 *
 * @param {LogicResultDoc[]} logicResultDocs The documents about to be written.
 * @param {string} targetVersion The version used to match view logics.
 */
export async function fillDeleteDocs(logicResultDocs: LogicResultDoc[], targetVersion: string) {
  const toFill = logicResultDocs.filter((d) => d.action === "delete" && !d.skipRunViewLogics &&
    (!d.doc || Object.keys(d.doc).length === 0) && findMatchingViewLogics(d, targetVersion)?.size);
  const results = await runWithConcurrency(
    toFill.map((d) => () => fillDeleteDoc(d, getDestPropAndDestPropId(d.dstPath).basePath)),
    getViewLogicsPublishConcurrency());
  const failed = results.filter(({status}) => status === "rejected").length;
  if (failed > 0) {
    console.warn(`Could not read ${failed} document(s) before deleting; their @views links may stay`);
  }
}

export async function queueRunViewLogics(
  targetVersion: string,
  appVersion: string,
  logicResultDocs: LogicResultDoc[],
  lastProcessedId?: string,
) {
  let toPublish: LogicResultDoc[];
  const chains = new Map<string, Array<{doc: LogicResultDoc; index: number}>>();
  try {
    toPublish = logicResultDocs.filter((d) =>
      findMatchingViewLogics(d, targetVersion)?.size &&
      !d.skipRunViewLogics &&
      ["create", "merge", "delete"].includes(d.action));

    for (let i = 0; i < toPublish.length; i++) {
      const d = toPublish[i];
      const {basePath} = getDestPropAndDestPropId(d.dstPath);
      let chain = chains.get(basePath);
      if (!chain) {
        chain = [];
        chains.set(basePath, chain);
      }
      chain.push({doc: d, index: i});
    }
  } catch (error: unknown) {
    if (error instanceof Error) {
      console.error(`Received error while publishing: ${error.message}`);
    } else {
      console.error("An unknown error occurred during publishing");
    }
    throw error;
  }

  const failures: {index: number; dstPath: string; error: unknown}[] = [];
  const tasks = [...chains.entries()].map(([basePath, docs]) => async () => {
    for (const {doc: d, index} of docs) {
      try {
        if (d.action === "delete" && (!d.doc || Object.keys(d.doc).length === 0)) {
          await fillDeleteDoc(d, basePath);
        }
        await VIEW_LOGICS_TOPIC.publishMessage({json: {
          doc: d, appVersion, targetVersion, lastProcessedId,
        }});
      } catch (error) {
        failures.push({index, dstPath: d.dstPath, error});
      }
    }
  });

  await runWithConcurrency(tasks, getViewLogicsPublishConcurrency());

  if (failures.length > 0) {
    failures.sort((a, b) => a.index - b.index);
    for (const f of failures) {
      const msg = f.error instanceof Error ? f.error.message : "An unknown error occurred during publishing";
      console.error(`Received error while publishing: ${f.dstPath}: ${msg}`);
    }
    const first = failures[0].error;
    const err: ViewLogicsPublishError = first instanceof Error ?
      first :
      new Error(typeof first === "string" ? first : "An unknown error occurred during publishing");
    err.failedDstPaths = failures.map((f) => f.dstPath);
    if (failures.length > 1) {
      err.message = `${err.message} (and ${failures.length - 1} more publish failures)`;
    }
    throw err;
  }
}

export async function runViewLogics(
  logicResultDoc: LogicResultDoc,
  targetVersion: string,
  appVersion: string,
  lastProcessedId?: string,
): Promise<LogicResult[]> {
  const matchingLogics = findMatchingViewLogics(logicResultDoc, targetVersion);
  if (!matchingLogics || matchingLogics.size === 0) {
    return [];
  }

  const logicResults = [];
  for (const logic of matchingLogics.values()) {
    const result = await executeLogicWithMetrics(
      logic.name,
      () => logic.viewLogicFn(logicResultDoc, targetVersion, appVersion, lastProcessedId),
    );
    logicResults.push(result);
  }
  return logicResults;
}

export async function onMessageViewLogicsQueue(event: CloudEvent<MessagePublishedData>) {
  if (await pubsubUtils.isProcessed(VIEW_LOGICS_TOPIC_NAME, event.id)) {
    return;
  }

  try {
    if (!event.data.message.json) {
      throw new Error("No json in message");
    }
    const {appVersion, targetVersion, doc, lastProcessedId} = event.data.message.json;
    const srcLogicResultDoc = reviveDateAndTimestamp(doc) as LogicResultDoc;

    logMemoryUsage("Before Running View Logics");
    const start = performance.now();
    const viewLogicResults: LogicResult[] = await exports.runViewLogics(srcLogicResultDoc, targetVersion, appVersion, lastProcessedId);
    const end = performance.now();
    logMemoryUsage("After Running View Logics");
    const metricExecutions = convertLogicResultsToMetricExecutions([...viewLogicResults]);
    for (const result of viewLogicResults) {
      const {name, execTime, status, message, documents, timeFinished} = result;
      const viewLogicRef = db.collection("@emberflow").doc("internal").collection("viewLogics").doc(name);
      if (process.env.JEST_WORKER_ID === undefined) {
        await queueInstructions(viewLogicRef.path, {
          totalExecTime: `+${execTime || 0}`,
          totalExecCount: "++",
        });

        const batch = db.batch();
        const execRef = db.collection("@emberflow").doc("internal").collection("viewLogicExecutions").doc();
        batch.set(execRef, {
          name,
          execDate: timeFinished || admin.firestore.Timestamp.now(),
          execTime: execTime || 0,
          status,
          message: message || null,
          srcLogicResultDoc,
          documentsCount: documents.length,
        }, {merge: true});

        for (const doc of documents) {
          const docRef = execRef.collection("docs").doc();
          batch.set(docRef, doc, {merge: true});
        }
        await batch.commit();
      }
    }

    const runViewLogicsMetricExecution: MetricExecution = {
      name: "runViewLogics",
      execTime: end - start,
    };
    await _mockable.saveMetricExecution([...metricExecutions, runViewLogicsMetricExecution]);

    logMemoryUsage("Before Expanding and Grouping View Logic Results");
    const viewLogicResultDocs: LogicResultDoc[] = [];
    while (viewLogicResults.length > 0) {
      const result = viewLogicResults.shift();
      if (result) {
        viewLogicResultDocs.push(...result.documents);
        (result.documents as any).length = 0;
      }
    }

    const dstPathViewLogicDocsMap: Map<string, LogicResultDoc[]> = await expandConsolidateAndGroupByDstPath(viewLogicResultDocs);
    logMemoryUsage("After Expanding and Grouping View Logic Results");

    await distributeFnNonTransactional(dstPathViewLogicDocsMap, appVersion, true);
    logMemoryUsage("After Distributing View Logic Results");

    await pubsubUtils.trackProcessedIds(VIEW_LOGICS_TOPIC_NAME, event.id);
    return "Processed view logics";
  } catch (e) {
    console.error("Error in onMessageViewLogicsQueue", e);
    if (e instanceof Error && e.message === "No json in message") {
      throw e;
    }
    throw new Error("No json in message");
  }
}

export const findMatchingViewLogics = (logicResultDoc: LogicResultDoc, targetVersion: string) => {
  const {
    action,
    doc,
    instructions,
    dstPath,
  } = logicResultDoc;
  const modifiedFields: string[] = [];
  if (doc) {
    modifiedFields.push(...Object.keys(doc));
  }
  if (instructions) {
    modifiedFields.push(...Object.keys(instructions));
  }
  const {basePath, destProp} = getDestPropAndDestPropId(dstPath);
  const {entity} = findMatchingDocPathRegex(basePath);
  if (!entity) {
    console.error("Entity should not be blank");
    return undefined;
  }

  const allConfigs = _mockable.getViewLogicConfigs();
  const matchingLogics = allConfigs.filter((viewLogicConfig) => {
    const isWithinTargetVersion = versionCompare(viewLogicConfig.version, targetVersion) <= 0;

    if (action === "delete") {
      // When deleting a document (destProp is undefined), match all reverse view logics
      // for this entity (including embedded propViews) so their source @views records get cleaned up.
      return viewLogicConfig.entity === entity &&
                (destProp ? viewLogicConfig.destProp === destProp : true) &&
                isWithinTargetVersion;
    }

    return viewLogicConfig.actionTypes.includes(action) &&
            (
              viewLogicConfig.modifiedFields === "all" ||
                viewLogicConfig.modifiedFields.some((field) => modifiedFields.includes(field))
            ) &&
            viewLogicConfig.entity === entity && (destProp ? viewLogicConfig.destProp === destProp : !viewLogicConfig.destProp) &&
            isWithinTargetVersion;
  })
    .reduce((acc, viewLogicConfig) => {
      const {name} = viewLogicConfig;
      if (!acc.has(name)) {
        acc.set(name, viewLogicConfig);
      } else {
        const viewLogicConfigPrev = acc.get(name)!;
        if (versionCompare(viewLogicConfigPrev.version, viewLogicConfig.version) < 0) {
          acc.set(name, viewLogicConfig);
        }
      }
      return acc;
    }, new Map<string, ViewLogicConfig>());

  return matchingLogics;
};

/**
 * Builds the LogicResultDoc(s) required to create an `@views` document that manually links a
 * view destination (`viewDstPath`) back to its source document (`srcPath`).
 *
 * This is intended for use inside back-fill patches that need to materialize an `@views` link
 * by hand. Rather than trusting caller-supplied values, the `srcProps` and `destEntity` recorded
 * in the produced `@views` document are derived from the registered {@link ViewDefinition}, so the
 * resulting document is guaranteed to be consistent with the framework's view logic. When the view
 * destination is an array-map property, an additional instruction is emitted to register the source
 * id in the destination's `@`-prefixed array, mirroring the automatic view-creation path.
 *
 * The returned docs are meant to be distributed through the normal framework pipeline (e.g. via
 * the same mechanism a patch uses to emit its LogicResultDocs), NOT written directly to Firestore.
 *
 * @param {string} srcPath The source document path (e.g. "users/1234").
 * @param {string} viewDstPath The view destination path (e.g. "users/1/posts/9#followers[1234]" or "servers/123#createdBy").
 * @return {LogicResultDoc[]} The merge (and, for array-map views, instruction) docs to distribute.
 * @throws {Error} If the src/dst entities cannot be resolved or no matching ViewDefinition is registered.
 */
export function createViewDoc(srcPath: string, viewDstPath: string): LogicResultDoc[] {
  const {entity: srcEntity} = findMatchingDocPathRegex(srcPath);
  if (!srcEntity) {
    throw new Error(`Cannot resolve src entity from srcPath: ${srcPath}`);
  }

  const {
    basePath: viewBasePath,
    destProp: viewDestProp,
  } = getDestPropAndDestPropId(viewDstPath);

  const {entity: destEntity} = findMatchingDocPathRegex(viewBasePath);
  if (!destEntity) {
    throw new Error(`Cannot resolve dest entity from viewDstPath: ${viewDstPath}`);
  }

  const matchingViewDefinitions = viewDefinitions.filter((viewDefinition) =>
    viewDefinition.srcEntity === srcEntity &&
    viewDefinition.destEntity === destEntity &&
    (viewDefinition.destProp?.name || undefined) === (viewDestProp || undefined)
  );
  if (matchingViewDefinitions.length === 0) {
    throw new Error(
      `No matching ViewDefinition found for srcEntity="${srcEntity}", destEntity="${destEntity}"` +
      `${viewDestProp ? `, destProp="${viewDestProp}"` : ""}`
    );
  }

  // When multiple versions of a definition match, use the latest one.
  const matchedViewDefinition = matchingViewDefinitions.reduce((latest, current) =>
    versionCompare(current.version, latest.version) > 0 ? current : latest
  );

  return buildViewCreatedLogicDocs(srcPath, viewDstPath, matchedViewDefinition.srcProps, destEntity);
}


