import * as admin from "firebase-admin";
import {firestore} from "firebase-admin";
import {MemoryOption} from "firebase-functions/v2/options";
import {SecretParam} from "firebase-functions/params";
import {ScheduledEvent} from "firebase-functions/v2/scheduler";
import Timestamp = firestore.Timestamp;
import DocumentData = firestore.DocumentData;
import {FormData} from "emberflow-admin-client/lib/types";
import {UserRecord} from "firebase-admin/auth";
import {PublishOptions} from "@google-cloud/pubsub";

export type FirebaseAdmin = typeof admin;

export interface FunctionConfig {
    memory?: MemoryOption;
    timeoutSeconds?: number;
    concurrency?: number;
    maxInstances?: number;
    minInstances?: number;
    retry?: boolean;
    /**
     * List of Firebase Secrets to bind to this function.
     * Required for Genkit/Gemini API keys.
     */
    secrets?: (string | SecretParam)[];
}

export interface ProjectConfig {
    projectId: string;
    region: string;
    rtdbName: string;
    budgetAlertTopicName: string;
    maxCostLimitPerFunction: number;
    specialCostLimitPerFunction: { [key: string]: number };
    functionsConfig?: {
        onFormSubmit?: FunctionConfig;
        onMessageSubmitFormQueue?: FunctionConfig;
        onMessageViewLogicsQueue?: FunctionConfig;
        onMessagePatchLogicsQueue?: FunctionConfig;
        onMessageForDistributionQueue?: FunctionConfig;
        onMessageInstructionsQueue?: FunctionConfig;
        onMessageGroupPatchQueue?: FunctionConfig;
        resetUsageStats?: FunctionConfig;
        cleanPubSubProcessedIds?: FunctionConfig;
        cleanMetricComputations?: FunctionConfig;
        cleanMetricExecutions?: FunctionConfig;
        cleanActionsAndForms?: FunctionConfig;
        cleanViewLogicExecutions?: FunctionConfig;
        cleanupCollections?: FunctionConfig;
        cleanupForms?: FunctionConfig;
        createMetricComputation?: FunctionConfig;
        hourlyBusinessLogics?: FunctionConfig;
        onDeleteFunctions?: FunctionConfig;
        onGroupPatchRequests?: FunctionConfig;
        onUserRegister?: FunctionConfig;
    };
    viewLogicsPublishConcurrency?: number;
    pubsubPublishOptions?: {
        viewLogics?: PublishOptions;
    };
    logicResultDocuments?: "all" | "errors-only" | "none";
    /**
     * What a business-logic error does to the form status (see README,
     * "Form status when a logic errors"). Opt-in; default "finished" keeps the
     * pre-2.4.0 behaviour. Unknown values warn once and fall back to "finished".
     */
    logicErrorFormStatus?: LogicErrorFormStatus;
    /**
     * Age-based pruning of RTDB `forms/{uid}/{formId}` by the scheduled `cleanupForms`
     * function (see README, "Form cleanup"). Optional; defaults apply when omitted.
     */
    formsCleanup?: FormsCleanupConfig;
}

export interface FormsCleanupConfig {
    /** Turns the `cleanupForms` run into a no-op. Default false. */
    disabled?: boolean;
    /** Forms created before now minus this are deleted. Default 7 days. */
    olderThan?: {
        value: number;
        unit: CleanupTimeUnit;
    };
    /** Stop the run after about this many deletes. Default 200,000. */
    maxDeletesPerRun?: number;
    /** Stop the run after about this many seconds. Default 420 (timeout is 540). */
    timeBudgetSeconds?: number;
    /** Users processed at once. Default 4. */
    userConcurrency?: number;
}

export type LogicErrorFormStatus = "finished" | "thrown-only" | "all";

export type ActionType = "create" | "update" | "delete";
export interface Action{
    eventContext: EventContext,
    actionType: ActionType;
    document: FirebaseFirestore.DocumentData;
    modifiedFields: DocumentData;
    user: DocumentData;
    status: "new" | "processing" | "processed" | "processed-with-errors";
    timeCreated: Timestamp;
    metadata: Record<string, any>;
    appVersion: string;
    message?: string
}

export type TxnGet = Readonly<Pick<firestore.Transaction, "get">>;

export type LogicResultDocAction = "create" | "merge" | "delete" | "copy" | "submit-form";
export type LogicResultDocPriority = "high" | "normal" | "low";
export interface LogicResultDoc{
    action: LogicResultDocAction;
    dstPath: string;
    priority?: LogicResultDocPriority;
    srcPath?: string;
    doc?: FirebaseFirestore.DocumentData;
    instructions?: Record<string, string>;
    skipEntityDuringRecursion?: string[];
    skipRunViewLogics?: boolean;
}
export interface SubmitFormDoc extends Omit<FormData, "@docPath"> {
  "@appVersion": string,
  "@submitFormAs"?: string,
}
export interface SubmitFormLogicResultDoc extends LogicResultDoc {
  action: "submit-form",
  skipRunViewLogics: true,
  doc: SubmitFormDoc,
}

export interface LedgerEntry {
    account: string;
    debit: number;
    credit: number;
    description?: string;
}

export interface JournalEntry {
    date: Timestamp;
    ledgerEntries: LedgerEntry[];
    equation: string;
    recordEntry?: boolean;
}

export type Instructions = { [key: string]: string | Instructions };
export interface InstructionsMessage{
    dstPath: string;
    instructions: Instructions;
}
export type GroupPatchType = "back-fill" | "patch-logics";

export interface GroupPatchMessage {
    collectionPath: string;
    patchType: GroupPatchType;
    backFillPatchName?: string;
    appVersion?: string;
    lastPatchedId?: string;
    hydrationState?: HydrationState;
    /**
     * Safety counter tracking how many times this patch chain has rescheduled
     * itself. Used by the circuit breaker to abort a runaway backfill that
     * keeps re-queuing without ever completing.
     */
    iteration?: number;
}

export type OneTimePatchFn = (
    collectionPath: string,
    docs: FirebaseFirestore.QueryDocumentSnapshot[],
) => Promise<void>;

export interface BackFillPatchConfig {
    name: string;
    patchFn: OneTimePatchFn;
}

export type GroupPatchRunStatus = "running" | "completed" | "error" | "reset";

export interface GroupPatchProgress {
    patchType: GroupPatchType;
    backFillPatchName?: string;
    collectionPath: string;
    status: GroupPatchRunStatus;
    lastPatchedId?: string;
    patchedCount?: number;
    startedAt?: Timestamp;
    updatedAt?: Timestamp;
    error?: string;
}

export interface HydrationState {
    pathSegments: string[];
    idx: number;
    queue: [string[], number][];
    hydratedPaths: string[];
}

export interface HydrationResult {
    documentPaths: string[];
    hydrationState?: HydrationState;
}

export interface LogicResult{
    name: string;
    status: "finished" | "error";
    nextPage?: AnyObject;
    message?: string;
    execTime?: number;
    timeFinished?: Timestamp;
    documents: LogicResultDoc[];
    documentsCount?: number;
    dstPaths?: string[];
    transactional?: boolean;
    version?: string;
    /**
     * Set by Emberflow (never by a logic) when this result was built from an
     * exception the logic threw, as opposed to a returned status "error".
     * A value a logic returns itself is stripped by Emberflow.
     */
    thrown?: boolean;
}
export type LogicFn = (txnGet: TxnGet, action: Action, sharedMap: Map<string, any>) => Promise<LogicResult>;
export type LogicActionType = "create" | "update" | "delete";
export type LogicConfigActionTypes = LogicActionType[] | "all";
export type LogicConfigEntities = string[] | "all";
export type LogicConfigModifiedFieldsType = "all" | string[];
export type LogicConfigFilterFn = (
    actionType: string,
    modifiedFields: FirebaseFirestore.DocumentData,
    document: FirebaseFirestore.DocumentData,
    entity: string,
    metadata: Record<string, any>,
) => boolean;
export interface LogicConfig{
    name: string;
    actionTypes: LogicConfigActionTypes;
    modifiedFields: LogicConfigModifiedFieldsType;
    entities: LogicConfigEntities;
    addtlFilterFn?: LogicConfigFilterFn;
    logicFn: LogicFn;
    version: string; // i.e. "xx.yy.zz"
    /**
     * The minimum @dataVersion required for this logic to run.
     * If not specified, it defaults to the logic's own 'version'.
     */
    minDataVersion?: string;
    /** @deprecated Use obsoleteStartingFromVersion instead. */
    obsoleteAfterVersion?: string;
    obsoleteStartingFromVersion?: string;
}

export type ViewLogicFn = (logicResultDoc: LogicResultDoc, targetVersion: string, appVersion: string, lastProcessedId?: string)
    => Promise<LogicResult>;
export interface ViewLogicConfig{
    name: string;
    actionTypes: LogicResultDocAction[];
    modifiedFields: LogicConfigModifiedFieldsType;
    entity: string;
    destProp?: string;
    viewLogicFn: ViewLogicFn;
    version: string;
}

export type PatchConfigFilterFn = (
  data: DocumentData,
) => boolean;
export type PatchLogicFn = (dstPath: string, data: DocumentData) => Promise<LogicResult>;
export interface PatchLogicConfig{
    name: string;
    entity: string;
    patchLogicFn: PatchLogicFn;
    addtlFilterFn?: PatchConfigFilterFn;
    version: string; // i.e. "xx.yy.zz"
}

export type HourlyLogicFn = (event: ScheduledEvent) => Promise<LogicResult>;
export interface HourlyLogicConfig {
    name: string;
    hourlyLogicFn: HourlyLogicFn;
}

export type SecurityStatus = "allowed" | "rejected"
export interface SecurityResult {
    status: SecurityStatus;
    message?: string;
}

export type SecurityFn = (txnGet: TxnGet, entity: string, docPath: string, document: FirebaseFirestore.DocumentData, actionType: LogicActionType,
                          modifiedFields: DocumentData, user: DocumentData) => Promise<SecurityResult>;
export interface SecurityConfig {
    entity: string;
    securityFn: SecurityFn;
    version: string; // i.e. "xx.yy.zz"
}

export interface ValidationResult {
    [key: string]: string[];
}
export type ValidatorFn = (document: DocumentData) => Promise<ValidationResult>;
export interface ValidatorConfig {
    entity: string;
    validatorFn: ValidatorFn;
    version: string; // i.e. "xx.yy.zz"
}
export type ValidateFormResult = [hasValidationErrors: boolean, validationResult: ValidationResult];

export type DestPropType = "map"|"array-map";
export interface ViewDefinitionOptions {
    syncCreate?: true | false;
}
export interface ViewDefinition {
    destEntity: string;
    destProp? : {
        name: string;
        type: DestPropType;
    }
    srcProps: string[];
    srcEntity: string;
    options?: ViewDefinitionOptions;
    version: string;
}

export interface EntityViewDefinitions {
    [entity: string]: {
        [property: string]: ViewDefinition;
    };
}

export type IdGenerator = (collectionPath: string) => Promise<string[]>;

export type ChunkableWhereFilterOp =
    | "in"
    | "not-in"
    | "array-contains-any";

export interface QueryCondition {
    fieldName: string;
    operator: firestore.WhereFilterOp;
    value: any;
}

export type CleanupTimeUnit = "hours" | "days" | "months";

export interface CleanupConfig {
    /** Exact collection path, or collection-group name when isCollectionGroup=true */
    collectionPath: string;
    /** If true, uses db.collectionGroup(collectionPath) */
    isCollectionGroup?: boolean;
    /** Timestamp/Date field used to compare against the cutoff */
    timestampField: string;
    /** Documents with timestampField < now-(value·unit) are deleted */
    olderThan: {
        value: number;
        unit: CleanupTimeUnit;
    };
    /**
     * Optional extra server-side filters, ANDed with the age threshold.
     * Reuses the existing QueryCondition type: { fieldName, operator, value }.
     * e.g. [{ fieldName: "hasTopic", operator: "==", value: false }]
     */
    conditions?: QueryCondition[];
    /** If true (default), each matched doc is deleted with its whole subtree. */
    recursive?: boolean;
    /**
     * If true, automatically queues view logics deletion events via queueRunViewLogics
     * for all deleted documents so denormalized views and reverse @views links
     * are automatically purged across target collections.
     */
    syncViews?: boolean;
    /**
     * Optional targetVersion used when syncViews is enabled. Defaults to "1.0.0".
     */
    targetVersion?: string;
    /**
     * Optional appVersion used when syncViews is enabled. Defaults to "1.0.0".
     */
    appVersion?: string;
    /**
     * Internal-only side-effect hook run per deleted batch (e.g. RTDB forms
     * cleanup). Set only by built-in framework entries; project configs omit it.
     */
    onBatchDeleted?: (snapshot: FirebaseFirestore.QuerySnapshot) => Promise<void>;
}

export type EntityCondition = Record<string, QueryCondition>;

export type AnyObject = { [key: string]: any };

export interface EventContext {
    id: string;
    uid: string;
    formId: string;
    docId: string;
    docPath: string;
    entity: string;
}

export type RunBusinessLogicStatus = {
    status: "running" | "done" | "no-matching-logics",
    logicResults: LogicResult[],
};

export type UserRegisterFn = (txnGet: TxnGet, user: UserRecord) => Promise<LogicResult>;

export type MetricExecution = {
  name: string,
  execTime: number,
};
