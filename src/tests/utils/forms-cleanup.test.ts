import * as admin from "firebase-admin";
import {ProjectConfig} from "../../types";
import {initializeEmberFlow} from "../../index";
import {dbStructure, Entity} from "../../sample-custom/db-structure";
import {securityConfigs} from "../../sample-custom/security";
import {validatorConfigs} from "../../sample-custom/validators";
import {patchLogicConfigs} from "../../sample-custom/patch-logics";
import {
  cleanupForms,
  decodePushIdTime,
  emulatorNamespace,
  encodePushIdTime,
  listFormUserIds,
  pruneUserForms,
  resolveFormsCleanupConfig,
} from "../../utils/forms-cleanup";

const baseProjectConfig: ProjectConfig = {
  projectId: "your-project-id",
  region: "asia-southeast1",
  rtdbName: "your-rtdb-name",
  budgetAlertTopicName: "budget-alerts",
  maxCostLimitPerFunction: 100,
  specialCostLimitPerFunction: {},
};
admin.initializeApp({
  databaseURL: "https://test-project.firebaseio.com",
});

function init(projectConfig: ProjectConfig = baseProjectConfig) {
  initializeEmberFlow({
    projectConfig,
    admin,
    dbStructure,
    Entity,
    securityConfigs,
    validatorConfigs,
    logicConfigs: [],
    patchLogicConfigs,
  });
}

const DAY = 86_400_000;
const NOW = new Date("2026-12-20T00:00:00.000Z").getTime();

// A push ID created at `ms`, with a fixed tail made unique by `n`.
function pushId(ms: number, n = 0): string {
  return encodePushIdTime(ms) + String(n).padStart(12, "0");
}

// In-memory stand-in for rtdb.ref() covering what forms-cleanup uses:
// orderByKey/startAfter/endAt/limitToFirst/get and a multi-path update of children.
class FakeRtdb {
  forms: Record<string, Record<string, unknown>> = {};
  updates: Array<{path: string; updates: Record<string, null>}> = [];
  failGetFor = new Set<string>();

  ref = (path?: string) => {
    if (!path) {
      return {toString: () => "https://test-project.firebaseio.com/"};
    }
    const uid = path.replace(/^forms\//, "");
    const state: {startAfter?: string; endAt?: string; limit?: number} = {};
    const query = {
      orderByKey: () => query,
      startAfter: (key: string) => {
        state.startAfter = key;
        return query;
      },
      endAt: (key: string) => {
        state.endAt = key;
        return query;
      },
      limitToFirst: (limit: number) => {
        state.limit = limit;
        return query;
      },
      get: async () => {
        if (this.failGetFor.has(uid)) {
          throw new Error(`read failed for ${uid}`);
        }
        const keys = Object.keys(this.forms[uid] ?? {}).sort()
          .filter((k) => state.startAfter === undefined || k > state.startAfter)
          .filter((k) => state.endAt === undefined || k <= state.endAt)
          .slice(0, state.limit);
        return {
          forEach: (fn: (child: {key: string}) => void) => keys.forEach((key) => fn({key})),
        };
      },
      update: async (updates: Record<string, null>) => {
        this.updates.push({path, updates});
        for (const key of Object.keys(updates)) {
          delete this.forms[uid][key];
        }
      },
    };
    // Each ref() call starts a fresh query, like the real SDK.
    return {
      orderByKey: () => {
        Object.keys(state).forEach((k) => delete (state as Record<string, unknown>)[k]);
        return query;
      },
      update: query.update,
    };
  };
}

describe("push-ID time helpers", () => {
  it("round-trips a time through encode and decode", () => {
    const id = pushId(NOW, 7);
    expect(id).toHaveLength(20);
    expect(decodePushIdTime(id)).toBe(NOW);
  });

  it("sorts the cutoff key between older and newer push IDs", () => {
    const cutoffKey = encodePushIdTime(NOW);
    expect(pushId(NOW - 1, 999) <= cutoffKey).toBe(true);
    expect(pushId(NOW, 0) > cutoffKey).toBe(true);
    expect(pushId(NOW + 1) > cutoffKey).toBe(true);
  });

  it("returns undefined for keys that are not push IDs", () => {
    expect(decodePushIdTime("abc")).toBeUndefined();
    expect(decodePushIdTime("not a push id with sp")).toBeUndefined();
    expect(decodePushIdTime("x".repeat(21))).toBeUndefined();
  });
});

describe("pruneUserForms", () => {
  let fake: FakeRtdb;

  beforeEach(() => {
    init();
    fake = new FakeRtdb();
    jest.spyOn(admin.database(), "ref").mockImplementation(fake.ref as any);
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  it("deletes forms older than the cutoff whatever their status, and keeps newer ones", async () => {
    const cutoffMs = NOW - 7 * DAY;
    const old1 = pushId(cutoffMs - 3 * DAY, 1);
    const old2 = pushId(cutoffMs - 1, 2);
    const fresh = pushId(cutoffMs + 1, 3);
    fake.forms.u1 = {
      [old1]: {"@status": "validation-error"},
      [old2]: {"@status": "submit"},
      [fresh]: {"@status": "finished"},
    };

    const result = await pruneUserForms("u1", {cutoffMs, shouldStop: () => false, onDeleted: () => undefined});

    expect(result).toEqual({deleted: 2, skipped: 0});
    expect(Object.keys(fake.forms.u1)).toEqual([fresh]);
    expect(fake.updates).toEqual([{path: "forms/u1", updates: {[old1]: null, [old2]: null}}]);
  });

  it("never deletes keys that are not push IDs, and pages past them", async () => {
    const cutoffMs = NOW - 7 * DAY;
    // "-0legacy" sorts before the cutoff key, so the range query returns it.
    fake.forms.u1 = {"-0legacy": {}, [pushId(cutoffMs - DAY)]: {}};

    const result = await pruneUserForms("u1", {cutoffMs, shouldStop: () => false, onDeleted: () => undefined});

    expect(result).toEqual({deleted: 1, skipped: 1});
    expect(Object.keys(fake.forms.u1)).toEqual(["-0legacy"]);
  });

  it("pages in 500s with startAfter until a short page", async () => {
    const cutoffMs = NOW - 7 * DAY;
    fake.forms.u1 = {};
    for (let i = 0; i < 1200; i++) {
      fake.forms.u1[pushId(cutoffMs - DAY, i)] = {};
    }
    const onDeleted = jest.fn();

    const result = await pruneUserForms("u1", {cutoffMs, shouldStop: () => false, onDeleted});

    expect(result.deleted).toBe(1200);
    expect(fake.updates.map((u) => Object.keys(u.updates).length)).toEqual([500, 500, 200]);
    expect(onDeleted.mock.calls).toEqual([[500], [500], [200]]);
  });

  it("stops between pages when shouldStop turns true", async () => {
    const cutoffMs = NOW - 7 * DAY;
    fake.forms.u1 = {};
    for (let i = 0; i < 1200; i++) {
      fake.forms.u1[pushId(cutoffMs - DAY, i)] = {};
    }
    let deleted = 0;

    const result = await pruneUserForms("u1", {
      cutoffMs,
      shouldStop: () => deleted >= 500,
      onDeleted: (n) => {
        deleted += n;
      },
    });

    expect(result.deleted).toBe(500);
    expect(Object.keys(fake.forms.u1)).toHaveLength(700);
  });

  it("does nothing for a user with no forms", async () => {
    const result = await pruneUserForms("nobody", {cutoffMs: NOW, shouldStop: () => false, onDeleted: () => undefined});
    expect(result).toEqual({deleted: 0, skipped: 0});
    expect(fake.updates).toEqual([]);
  });
});

describe("listFormUserIds", () => {
  const originalEmulatorHost = process.env.FIREBASE_DATABASE_EMULATOR_HOST;
  let fetchSpy: jest.SpyInstance;

  beforeEach(() => {
    init();
    jest.spyOn(admin.database(), "ref").mockImplementation(new FakeRtdb().ref as any);
    fetchSpy = jest.spyOn(global, "fetch").mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => ({u1: true, u2: true}),
    } as Response);
  });

  afterEach(() => {
    jest.restoreAllMocks();
    if (originalEmulatorHost === undefined) {
      delete process.env.FIREBASE_DATABASE_EMULATOR_HOST;
    } else {
      process.env.FIREBASE_DATABASE_EMULATOR_HOST = originalEmulatorHost;
    }
  });

  it("does a shallow REST read of forms/ with the Admin credential's token", async () => {
    delete process.env.FIREBASE_DATABASE_EMULATOR_HOST;
    const getAccessToken = jest.fn().mockResolvedValue({access_token: "tok", expires_in: 3600});
    jest.spyOn(admin, "app").mockReturnValue({options: {credential: {getAccessToken}}} as any);

    await expect(listFormUserIds()).resolves.toEqual(["u1", "u2"]);
    expect(fetchSpy).toHaveBeenCalledWith(
      "https://test-project.firebaseio.com/forms.json?shallow=true",
      {headers: {Authorization: "Bearer tok"}},
    );
  });

  it("calls the emulator with its namespace and owner token when the RTDB emulator is set", async () => {
    process.env.FIREBASE_DATABASE_EMULATOR_HOST = "127.0.0.1:9000";
    await listFormUserIds();
    expect(fetchSpy).toHaveBeenCalledWith(
      "http://127.0.0.1:9000/forms.json?ns=test-project&shallow=true",
      {headers: {Authorization: "Bearer owner"}},
    );
  });

  it("reads the emulator namespace from databaseURL's ?ns=, or falls back to the project", () => {
    const appSpy = jest.spyOn(admin, "app");
    appSpy.mockReturnValue({options: {databaseURL: "http://127.0.0.1:9000/?ns=my-ns"}} as any);
    expect(emulatorNamespace()).toBe("my-ns");
    appSpy.mockReturnValue({options: {databaseURL: "https://my-db.asia-southeast1.firebasedatabase.app"}} as any);
    expect(emulatorNamespace()).toBe("my-db");
    appSpy.mockReturnValue({options: {projectId: "proj"}} as any);
    expect(emulatorNamespace()).toBe("proj-default-rtdb");
  });

  it("returns no users when forms/ is empty", async () => {
    process.env.FIREBASE_DATABASE_EMULATOR_HOST = "127.0.0.1:9000";
    fetchSpy.mockResolvedValue({ok: true, status: 200, json: async () => null} as Response);
    await expect(listFormUserIds()).resolves.toEqual([]);
  });

  it("throws on a failed shallow read", async () => {
    process.env.FIREBASE_DATABASE_EMULATOR_HOST = "127.0.0.1:9000";
    fetchSpy.mockResolvedValue({ok: false, status: 401} as Response);
    await expect(listFormUserIds()).rejects.toThrow("HTTP 401");
  });
});

describe("cleanupForms", () => {
  const originalEmulatorHost = process.env.FIREBASE_DATABASE_EMULATOR_HOST;
  let fake: FakeRtdb;
  let infoSpy: jest.SpyInstance;

  beforeEach(() => {
    jest.useFakeTimers({doNotFake: ["nextTick", "setImmediate", "queueMicrotask"]});
    jest.setSystemTime(NOW);
    process.env.FIREBASE_DATABASE_EMULATOR_HOST = "127.0.0.1:9000";
    init();
    fake = new FakeRtdb();
    jest.spyOn(admin.database(), "ref").mockImplementation(fake.ref as any);
    jest.spyOn(global, "fetch").mockImplementation(async () => ({
      ok: true,
      status: 200,
      json: async () => Object.fromEntries(Object.keys(fake.forms).map((uid) => [uid, true])),
    } as Response));
    infoSpy = jest.spyOn(console, "info").mockImplementation();
  });

  afterEach(() => {
    jest.useRealTimers();
    jest.restoreAllMocks();
    if (originalEmulatorHost === undefined) {
      delete process.env.FIREBASE_DATABASE_EMULATOR_HOST;
    } else {
      process.env.FIREBASE_DATABASE_EMULATOR_HOST = originalEmulatorHost;
    }
  });

  it("prunes forms older than 7 days for every user by default", async () => {
    const keep = pushId(NOW - 6 * DAY);
    fake.forms = {
      u1: {[pushId(NOW - 8 * DAY)]: {}, [keep]: {}},
      u2: {[pushId(NOW - 30 * DAY)]: {}},
      u3: {[keep]: {}},
    };

    await cleanupForms();

    expect(fake.forms).toEqual({u1: {[keep]: {}}, u2: {}, u3: {[keep]: {}}});
    expect(infoSpy).toHaveBeenCalledWith(
      expect.stringMatching(/^cleanupForms: deleted 2 forms \(skipped 0\) across 3 users in \d+s, 0 users failed$/),
    );
  });

  it("uses projectConfig.formsCleanup.olderThan", async () => {
    init({...baseProjectConfig, formsCleanup: {olderThan: {value: 1, unit: "days"}}});
    fake.forms = {u1: {[pushId(NOW - 2 * DAY)]: {}, [pushId(NOW - 12 * 3600_000)]: {}}};

    await cleanupForms();

    expect(Object.keys(fake.forms.u1)).toEqual([pushId(NOW - 12 * 3600_000)]);
  });

  it("does nothing when disabled", async () => {
    init({...baseProjectConfig, formsCleanup: {disabled: true}});
    fake.forms = {u1: {[pushId(NOW - 30 * DAY)]: {}}};

    await cleanupForms();

    expect(Object.keys(fake.forms.u1)).toHaveLength(1);
    expect(global.fetch).not.toHaveBeenCalled();
  });

  it("stops at maxDeletesPerRun and says the next run continues", async () => {
    init({...baseProjectConfig, formsCleanup: {maxDeletesPerRun: 500, userConcurrency: 1}});
    fake.forms = {u1: {}, u2: {}};
    for (let i = 0; i < 600; i++) {
      fake.forms.u1[pushId(NOW - 30 * DAY, i)] = {};
      fake.forms.u2[pushId(NOW - 30 * DAY, i)] = {};
    }

    await cleanupForms();

    const remaining = Object.keys(fake.forms.u1).length + Object.keys(fake.forms.u2).length;
    expect(remaining).toBe(700);
    expect(infoSpy).toHaveBeenCalledWith(expect.stringContaining("the next run continues"));
  });

  it("isolates a failing user and keeps going", async () => {
    const errorSpy = jest.spyOn(console, "error").mockImplementation();
    fake.forms = {u1: {[pushId(NOW - 30 * DAY)]: {}}, u2: {[pushId(NOW - 30 * DAY)]: {}}};
    fake.failGetFor.add("u1");

    await cleanupForms();

    expect(fake.forms.u2).toEqual({});
    expect(errorSpy).toHaveBeenCalledWith("cleanupForms failed for forms/u1", expect.any(Error));
    expect(infoSpy).toHaveBeenCalledWith(expect.stringContaining("1 users failed"));
  });
});

describe("resolveFormsCleanupConfig", () => {
  it("fills defaults and keeps overrides", () => {
    init({...baseProjectConfig, formsCleanup: {userConcurrency: 2}});
    expect(resolveFormsCleanupConfig()).toEqual({
      disabled: false,
      olderThan: {value: 7, unit: "days"},
      maxDeletesPerRun: 200_000,
      timeBudgetSeconds: 420,
      userConcurrency: 2,
    });
  });
});
