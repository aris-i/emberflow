/* eslint-disable require-jsdoc */
// Emulator QA for cleanupForms (RTDB forms pruned by their own age) and for the
// @actions cleanup no longer touching RTDB. Run from the repo root after `npm run build`:
//
//   npx firebase-tools emulators:exec --config qa/firebase.json \
//     --only database,firestore --project demo-emberflow \
//     "node qa/forms-cleanup-emulator.js"
//
// It talks only to the local emulators (demo-* project) and exits non-zero on any failure.
const admin = require("firebase-admin");

if (!process.env.FIREBASE_DATABASE_EMULATOR_HOST || !process.env.FIRESTORE_EMULATOR_HOST) {
  console.error("Run this under `firebase emulators:exec` (database and firestore).");
  process.exit(2);
}

admin.initializeApp({
  projectId: "demo-emberflow",
  databaseURL: "https://demo-emberflow-default-rtdb.firebaseio.com",
});

const emberflow = require("../lib/index");
const {dbStructure, Entity} = require("../lib/sample-custom/db-structure");
const {securityConfigs} = require("../lib/sample-custom/security");
const {validatorConfigs} = require("../lib/sample-custom/validators");
const {patchLogicConfigs} = require("../lib/sample-custom/patch-logics");
const {cleanupForms, encodePushIdTime, listFormUserIds} = require("../lib/utils/forms-cleanup");
const {cleanupCollections} = require("../lib/utils/cleanup");

const DAY = 86_400_000;
const results = [];

function init(formsCleanup) {
  emberflow.initializeEmberFlow({
    projectConfig: {
      projectId: "demo-emberflow",
      region: "asia-southeast1",
      rtdbName: "demo-emberflow-default-rtdb",
      budgetAlertTopicName: "budget-alerts",
      maxCostLimitPerFunction: 100,
      specialCostLimitPerFunction: {},
      formsCleanup,
    },
    admin,
    dbStructure,
    Entity,
    securityConfigs,
    validatorConfigs,
    logicConfigs: [],
    patchLogicConfigs,
  });
}

function pushId(ms, n = 0) {
  return encodePushIdTime(ms) + String(n).padStart(12, "0");
}

function form(status, ageMs) {
  return {
    "@status": status,
    "formData": JSON.stringify({"@docPath": "users/x", "@actionType": "create"}),
    "submittedAt": Date.now() - ageMs,
  };
}

function check(name, ok, detail = "") {
  results.push({name, ok});
  console.log(`${ok ? "PASS" : "FAIL"}  ${name}${detail ? `  (${detail})` : ""}`);
}

async function keysOf(uid) {
  const snap = await admin.database().ref(`forms/${uid}`).get();
  return Object.keys(snap.val() || {}).sort();
}

async function seed() {
  const now = Date.now();
  const forms = {uA: {}, uB: {}, uC: {}, uD: {}};
  const statuses = ["finished", "validation-error", "security-error", "error", "cancelled", "submit", "processing"];
  // uA: 1,200 forms 8-60 days old (all statuses) and 3 fresh ones. Exercises paging.
  for (let i = 0; i < 1200; i++) {
    const age = (8 + (i % 53)) * DAY;
    forms.uA[pushId(now - age, i)] = form(statuses[i % statuses.length], age);
  }
  const freshA = [1, 2, 3].map((i) => pushId(now - i * DAY, 9000 + i));
  freshA.forEach((k) => {
    forms.uA[k] = form("finished", DAY);
  });
  // uB: one of each kind of form that never produced an @actions doc, plus edge keys.
  const justOld = pushId(now - 7 * DAY - 60_000, 1);
  const justFresh = pushId(now - 7 * DAY + 60_000, 2);
  const freshB = pushId(now - 2 * DAY, 7);
  Object.assign(forms.uB, {
    [pushId(now - 10 * DAY, 3)]: form("validation-error", 10 * DAY),
    [pushId(now - 10 * DAY, 4)]: form("security-error", 10 * DAY),
    [pushId(now - 10 * DAY, 5)]: form("submit", 10 * DAY),
    [pushId(now - 10 * DAY, 6)]: form("processing", 10 * DAY),
    [justOld]: form("finished", 7 * DAY),
    [justFresh]: form("finished", 7 * DAY),
    [freshB]: form("processing", 2 * DAY),
    "-0legacy": form("finished", 100 * DAY),
    "123": form("finished", 100 * DAY),
    "legacyKey": form("finished", 100 * DAY),
  });
  // uC: fresh only. uD: old only.
  forms.uC[pushId(now - DAY, 1)] = form("finished", DAY);
  forms.uD[pushId(now - 90 * DAY, 1)] = form("error", 90 * DAY);
  await admin.database().ref("forms").set(forms);
  return {freshA, justOld, justFresh, freshB};
}

async function scenarioDefaults() {
  console.log("\n== 1. Default run (7 days) ==");
  init(undefined);
  const {freshA, justFresh, freshB} = await seed();
  const uids = (await listFormUserIds()).sort();
  check("shallow REST lists every uid under forms/", JSON.stringify(uids) === JSON.stringify(["uA", "uB", "uC", "uD"]), uids.join(","));

  const t0 = Date.now();
  await cleanupForms();
  const secs = ((Date.now() - t0) / 1000).toFixed(1);

  const a = await keysOf("uA");
  check("uA: 1,200 old forms deleted across pages, 3 fresh kept", JSON.stringify(a) === JSON.stringify([...freshA].sort()), `${a.length} left, ${secs}s`);
  const b = await keysOf("uB");
  const expectedB = ["-0legacy", "123", "legacyKey", justFresh, freshB].sort();
  check("uB: validation/security-error, stuck submit/processing and just-over-7-day forms deleted",
    JSON.stringify(b) === JSON.stringify(expectedB), `left: ${b.join(", ")}`);
  check("uB: non-push keys (-0legacy, 123, legacyKey) never deleted", ["-0legacy", "123", "legacyKey"].every((k) => b.includes(k)));
  check("uB: form just under 7 days kept", b.includes(justFresh));
  check("uC: fresh-only user untouched", (await keysOf("uC")).length === 1);
  check("uD: old-only user emptied", (await keysOf("uD")).length === 0);
}

async function scenarioCapAndResume() {
  console.log("\n== 2. maxDeletesPerRun 500, one user at a time, then a second run ==");
  init({maxDeletesPerRun: 500, userConcurrency: 1});
  await seed();
  await cleanupForms();
  const left1 = (await keysOf("uA")).length + (await keysOf("uB")).length + (await keysOf("uD")).length;
  // 1,206 old push-ID forms in total (uA 1,200, uB 5, uD 1); the first run stops after 500-1,000.
  check("first run stops at the cap between pages", left1 > 1206 - 1000 + 9 && left1 < 1206 + 9, `${left1} forms left in uA+uB+uD`);
  init({userConcurrency: 1});
  await cleanupForms();
  const left2 = (await keysOf("uA")).length + (await keysOf("uB")).length + (await keysOf("uD")).length;
  check("second run finishes the rest", left2 === 3 + 5, `${left2} left (3 fresh in uA, 2 fresh + 3 non-push in uB)`);
}

async function scenarioDisabled() {
  console.log("\n== 3. disabled ==");
  init({disabled: true});
  await seed();
  await cleanupForms();
  check("disabled run deletes nothing", (await keysOf("uA")).length === 1203);
}

async function scenarioCustomAge() {
  console.log("\n== 4. olderThan 30 days ==");
  init({olderThan: {value: 30, unit: "days"}});
  await seed();
  await cleanupForms();
  const a = (await keysOf("uA")).length;
  // uA ages are 8..60 days by i % 53: ages 8..29 (22 of 53 buckets) stay.
  let expected = 3;
  for (let i = 0; i < 1200; i++) {
    if (8 + (i % 53) < 30) expected++;
  }
  check("only forms older than 30 days deleted", a === expected, `${a} left, expected ${expected}`);
}

async function scenarioActionsDecoupled() {
  console.log("\n== 5. @actions cleanup no longer touches RTDB ==");
  init(undefined);
  const now = Date.now();
  const formId = pushId(now - DAY, 42);
  await admin.database().ref(`forms/uE/${formId}`).set(form("finished", DAY));
  const actionRef = admin.firestore().collection("@actions").doc("old-action");
  await actionRef.set({
    timeCreated: admin.firestore.Timestamp.fromMillis(now - 8 * DAY),
    eventContext: {uid: "uE", formId},
  });
  await cleanupCollections({});
  check("old @actions doc deleted", !(await actionRef.get()).exists);
  check("its RTDB form left for cleanupForms to judge by age", (await keysOf("uE")).includes(formId));
}

(async () => {
  try {
    await scenarioDefaults();
    await scenarioCapAndResume();
    await scenarioDisabled();
    await scenarioCustomAge();
    await scenarioActionsDecoupled();
  } catch (e) {
    console.error(e);
    results.push({name: "uncaught error", ok: false});
  }
  const failed = results.filter((r) => !r.ok);
  console.log(`\n${results.length - failed.length}/${results.length} checks passed`);
  await Promise.all(admin.apps.map((app) => app.delete()));
  process.exit(failed.length ? 1 : 0);
})();
