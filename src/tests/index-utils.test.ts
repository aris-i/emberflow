import * as admin from "firebase-admin";
import {firestore} from "firebase-admin";
import {Readable} from "stream";
import * as indexUtils from "../index-utils";
import {
  convertLogicResultsToMetricExecutions,
  createMetricComputation,
} from "../index-utils";
import {_mockable, db, initializeEmberFlow} from "../index";
import {
  Action,
  LogicConfig,
  LogicResult,
  LogicResultDoc,
  LogicResultDocAction,
  ProjectConfig,
  SecurityConfig,
  SubmitFormDoc,
  TxnGet,
  ValidatorConfig,
  ViewLogicConfig,
} from "../types";
import {dbStructure, Entity} from "../sample-custom/db-structure";
import {securityConfigs} from "../sample-custom/security";
import {validatorConfigs} from "../sample-custom/validators";
import {expandAndGroupDocPathsByEntity} from "../utils/paths";
import {BatchUtil} from "../utils/batch";
import * as distribution from "../utils/distribution";
import * as forms from "../utils/forms";
import {DocumentReference} from "firebase-admin/lib/firestore";
import type {ScheduledEvent} from "firebase-functions/v2/scheduler";
import * as viewLogics from "../logics/view-logics";
import {runViewLogics} from "../logics/view-logics";
import * as patchLogics from "../logics/patch-logics";
import {patchLogicConfigs} from "../sample-custom/patch-logics";
import {FormActionType} from "emberflow-admin-client/lib/types";
import Timestamp = firestore.Timestamp;
import CollectionReference = firestore.CollectionReference;

// should mock when using initializeEmberFlow and testing db.doc() calls count
jest.spyOn(indexUtils, "createMetricLogicDoc").mockResolvedValue();

jest.spyOn(console, "log").mockImplementation();
jest.spyOn(console, "info").mockImplementation();

const projectConfig: ProjectConfig = {
  projectId: "your-project-id",
  region: "asia-southeast1",
  rtdbName: "your-rtdb-name",
  budgetAlertTopicName: "budget-alerts",
  maxCostLimitPerFunction: 100,
  specialCostLimitPerFunction: {
    function1: 50,
    function2: 75,
    function3: 120,
  },
};

admin.initializeApp({
  databaseURL: "https://test-project.firebaseio.com",
});

const txnGet: TxnGet = {
  get: jest.fn(),
};

const txnGetFnMock = jest.fn();
const transactionSetMock = jest.fn();
const transactionUpdateMock = jest.fn();
const transactionMock = {
  get: txnGetFnMock,
  set: transactionSetMock,
  update: transactionUpdateMock,
  delete: jest.fn(),
} as any;

jest.mock("../utils/paths", () => {
  const originalModule = jest.requireActual("../utils/paths");

  return {
    ...originalModule,
    expandAndGroupDocPathsByEntity: jest.fn(),
  };
});

describe("distributeDoc", () => {
  let dbSpy: jest.SpyInstance;
  let queueRunViewLogicsSpy: jest.SpyInstance;
  let queueInstructionsSpy: jest.SpyInstance;
  let dbDoc: admin.firestore.DocumentReference<admin.firestore.DocumentData>;
  const batch = BatchUtil.create();
  jest.spyOn(BatchUtil, "create").mockImplementation(() => batch);
  const appVersion = "1.0.0";

  beforeEach(() => {
    dbDoc = ({
      set: jest.fn().mockResolvedValue({}),
      update: jest.fn().mockResolvedValue({}),
      delete: jest.fn().mockResolvedValue({}),
      get: jest.fn().mockResolvedValue({exists: true, data: () => ({})}),
      id: "test-doc-id",
    } as unknown) as admin.firestore.DocumentReference<admin.firestore.DocumentData>;
    dbSpy = jest.spyOn(admin.firestore(), "doc").mockReturnValue(dbDoc);
    queueRunViewLogicsSpy = jest.spyOn(viewLogics, "queueRunViewLogics").mockResolvedValue();
    queueInstructionsSpy = jest.spyOn(distribution, "queueInstructions").mockResolvedValue();
  });

  afterEach(() => {
    dbSpy.mockRestore();
    queueInstructionsSpy.mockRestore();
    queueRunViewLogicsSpy.mockRestore();
    transactionSetMock.mockRestore();
  });

  it("should create a document to dstPath", async () => {
    const logicResultDoc: LogicResultDoc = {
      action: "create",
      priority: "normal",
      dstPath: "/users/test-user-id/documents/test-doc-id",
      doc: {name: "test-doc-name-updated"},
    };
    const expectedData = {
      ...logicResultDoc.doc,
      "@id": "test-doc-id",
      "@dateCreated": expect.any(Timestamp),
    };

    await indexUtils.distributeDoc(logicResultDoc, appVersion);
    expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
    expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
    expect(dbDoc.set).toHaveBeenCalledTimes(1);
    expect(dbDoc.set).toHaveBeenCalledWith(expectedData, {merge: true});
  });

  it("should merge a document to dstPath", async () => {
    const logicResultDoc: LogicResultDoc = {
      action: "merge",
      priority: "normal",
      dstPath: "/users/test-user-id/documents/test-doc-id",
      doc: {name: "test-doc-name-updated"},
    };
    const expectedData = {
      ...logicResultDoc.doc,
      "@id": "test-doc-id",
    };

    await indexUtils.distributeDoc(logicResultDoc, appVersion);
    expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
    expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");

    const dstDocRef = db.doc("/users/test-user-id/documents/test-doc-id");
    expect(dstDocRef.set).toHaveBeenCalledWith(expectedData, {merge: true});
  });

  it("should merge a document to dstPath and queue instructions", async () => {
    const logicResultDoc: LogicResultDoc = {
      action: "merge",
      priority: "normal",
      doc: {name: "test-doc-name-updated"},
      instructions: {
        "count": "++",
        "score": "+5",
        "minusCount": "--",
        "minusScore": "-3",
      },
      dstPath: "/users/test-user-id/documents/test-doc-id",
    };
    const expectedData = {
      ...logicResultDoc.doc,
      "@id": "test-doc-id",
    };

    await indexUtils.distributeDoc(logicResultDoc, appVersion);
    expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
    expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
    expect(queueInstructionsSpy).toHaveBeenCalledTimes(1);
    expect(queueInstructionsSpy).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id", logicResultDoc.instructions);

    const dstDocRef = db.doc(logicResultDoc.dstPath);
    expect(dstDocRef.set).toHaveBeenCalledWith(expectedData, {merge: true});
  });

  it("should add parsed instructions to destPropId field if has destPropId", async () => {
    transactionSetMock.mockReset();
    const logicResultDoc: LogicResultDoc = {
      action: "merge",
      priority: "normal",
      doc: {name: "test-doc-name-updated"},
      instructions: {
        "count": "++",
        "score": "+5",
        "minusCount": "--",
        "minusScore": "-3",
      },
      dstPath: "/users/test-user-id/documents/test-doc-id#destination[sampleDestPropId]",
    };
    const expectedData = {
      destination: {
        sampleDestPropId: {
          ...logicResultDoc.doc,
        },
      },
    };

    await indexUtils.distributeDoc(logicResultDoc, appVersion, undefined, transactionMock);
    expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
    expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
    expect(queueInstructionsSpy).not.toHaveBeenCalled();

    const expectedInstructions = {
      destination: {
        sampleDestPropId: {
          "count": admin.firestore.FieldValue.increment(1),
          "score": admin.firestore.FieldValue.increment(5),
          "minusCount": admin.firestore.FieldValue.increment(-1),
          "minusScore": admin.firestore.FieldValue.increment(-3),
        },
      },
    };

    const dstDocRef = db.doc(logicResultDoc.dstPath);
    expect(transactionSetMock).toHaveBeenNthCalledWith(1, dstDocRef, expectedInstructions, {merge: true});
    expect(transactionSetMock).toHaveBeenNthCalledWith(2, dstDocRef, expectedData, {merge: true});
  });

  it("should not merge when document is undefined", async () => {
    const logicResultDoc: LogicResultDoc = {
      action: "merge",
      priority: "normal",
      dstPath: "/users/test-user-id/documents/test-doc-id",
    };

    await indexUtils.distributeDoc(logicResultDoc, appVersion);
    expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
    expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
    expect(dbDoc.update).not.toHaveBeenCalled();
  });

  it("should delete a document from dstPath", async () => {
    const logicResultDoc: LogicResultDoc = {
      action: "delete",
      priority: "normal",
      dstPath: "/users/test-user-id/documents/test-doc-id",
    };

    await indexUtils.distributeDoc(logicResultDoc, appVersion);
    expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
    expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
    expect(dbDoc.delete).toHaveBeenCalledTimes(1);
    expect(dbDoc.delete).toHaveBeenCalled();
  });

  it("should queue a document to submit form", async () => {
    const queueSubmitFormSpy =
      jest.spyOn(forms, "queueSubmitForm").mockResolvedValue("test-message-id");
    const logicResultDoc: LogicResultDoc = {
      action: "submit-form",
      priority: "normal",
      doc: {
        "name": "test-doc-name-updated",
        "@appVersion": "1.0.0",
        "@actionType": "merge" as FormActionType,
        "@docPath": "/users/test-user-id/documents/test-doc-id",
      } as SubmitFormDoc,
      dstPath: "/users/test-user-id/documents/test-doc-id",
    };

    await indexUtils.distributeDoc(logicResultDoc, appVersion, batch);
    expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
    expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
    expect(queueSubmitFormSpy).toHaveBeenCalledTimes(1);
    expect(queueSubmitFormSpy).toHaveBeenCalledWith(logicResultDoc.doc);
    expect(queueRunViewLogicsSpy).toHaveBeenCalledTimes(0);

    queueSubmitFormSpy.mockRestore();
  });

  describe("transactional", () => {
    it("should process instructions if using transaction", async () => {
      const logicResultDoc: LogicResultDoc = {
        action: "merge",
        priority: "normal",
        doc: {name: "test-doc-name-updated"},
        instructions: {
          "count": "++",
          "score": "+5",
          "minusCount": "--",
          "minusScore": "-3",
        },
        dstPath: "/users/test-user-id/documents/test-doc-id",
      };
      const expectedData = {
        ...logicResultDoc.doc,
        "@id": "test-doc-id",
      };

      await indexUtils.distributeDoc(logicResultDoc, appVersion, undefined, transactionMock);
      expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
      expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
      expect(queueInstructionsSpy).not.toHaveBeenCalled();

      const expectedInstructions = {
        "count": admin.firestore.FieldValue.increment(1),
        "score": admin.firestore.FieldValue.increment(5),
        "minusCount": admin.firestore.FieldValue.increment(-1),
        "minusScore": admin.firestore.FieldValue.increment(-3),
      };
      const dstDocRef = db.doc(logicResultDoc.dstPath);
      expect(transactionSetMock).toHaveBeenNthCalledWith(1, dstDocRef, expectedInstructions, {merge: true});
      expect(transactionSetMock).toHaveBeenNthCalledWith(2, dstDocRef, expectedData, {merge: true});
    });

    it("should allow submit-form logicResultDoc in transaction (handled later)", async () => {
      const logicResultDoc: LogicResultDoc = {
        action: "submit-form",
        priority: "normal",
        doc: {
          "@actionType": "merge",
          "name": "test-doc-name-updated",
        },
        dstPath: "/users/test-user-id/documents/test-doc-id",
      };

      const debugSpy = jest.spyOn(console, "debug").mockImplementation();
      await indexUtils.distributeDoc(logicResultDoc, appVersion, undefined, transactionMock);
      expect(debugSpy).toHaveBeenCalledWith("Submit-form in transactional logic result will be handled after transaction success");
      expect(transactionSetMock).toHaveBeenCalledTimes(0);
      debugSpy.mockRestore();
    });
  });

  describe("batched", () => {
    it("should create a document to dstPath", async () => {
      const batchSetSpy = jest.spyOn(batch, "set").mockResolvedValue(undefined);
      const logicResultDoc: LogicResultDoc = {
        action: "create",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id",
        doc: {name: "test-doc-name-updated"},
      };
      const expectedData = {
        ...logicResultDoc.doc,
        "@id": "test-doc-id",
        "@dateCreated": expect.any(Timestamp),
      };

      await indexUtils.distributeDoc(logicResultDoc, appVersion, batch);
      expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
      expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
      expect(batchSetSpy).toHaveBeenCalledTimes(1);
      expect(batchSetSpy.mock.calls[0][1]).toEqual(expectedData);

      batchSetSpy.mockRestore();
    });

    it("should merge a document to dstPath", async () => {
      const batchSetSpy = jest.spyOn(batch, "set").mockResolvedValue(undefined);
      const logicResultDoc: LogicResultDoc = {
        action: "merge",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id",
        doc: {name: "test-doc-name-updated"},
      };
      const expectedData = {
        ...logicResultDoc.doc,
        "@id": "test-doc-id",
      };

      await indexUtils.distributeDoc(logicResultDoc, appVersion, batch);
      expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
      expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
      expect(batchSetSpy).toHaveBeenCalledTimes(1);
      expect(batchSetSpy.mock.calls[0][1]).toEqual(expectedData);

      batchSetSpy.mockRestore();
    });

    it("should a delete document from dstPath", async () => {
      const batchDeleteSpy = jest.spyOn(batch, "deleteDoc").mockResolvedValue(undefined);
      const logicResultDoc: LogicResultDoc = {
        action: "delete",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id",
      };

      await indexUtils.distributeDoc(logicResultDoc, appVersion, batch);
      expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
      expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
      expect(batchDeleteSpy).toHaveBeenCalledTimes(1);

      batchDeleteSpy.mockRestore();
    });
  });

  describe("map destProp", () => {
    it("should create destProp", async () => {
      const logicResultDoc: LogicResultDoc = {
        action: "create",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id#createdBy",
        doc: {name: "test-doc-name-updated"},
      };
      const expectedData = {
        "createdBy": logicResultDoc.doc,
      };

      await indexUtils.distributeDoc(logicResultDoc, appVersion);
      expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
      expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");

      const dstDocRef = db.doc(logicResultDoc.dstPath);
      expect(dstDocRef.set).toHaveBeenCalledTimes(1);
      expect(dstDocRef.set).toHaveBeenCalledWith(expectedData, {merge: true});
    });

    it("should update destProp", async () => {
      const logicResultDoc: LogicResultDoc = {
        action: "merge",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id#createdBy",
        doc: {name: "test-doc-name-updated"},
      };
      const expectedData = {
        "createdBy": {
          name: "test-doc-name-updated",
        },
      };

      await indexUtils.distributeDoc(logicResultDoc, appVersion);
      expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
      expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");

      const dstDocRef = db.doc(logicResultDoc.dstPath);
      expect(dstDocRef.set).toHaveBeenCalledTimes(1);
      expect(dstDocRef.set).toHaveBeenCalledWith(expectedData, {merge: true});
    });

    it("should delete destProp", async () => {
      const logicResultDoc: LogicResultDoc = {
        action: "delete",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id#createdBy",
      };
      await indexUtils.distributeDoc(logicResultDoc, appVersion);
      expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
      expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");

      const dstDocRef = db.doc(logicResultDoc.dstPath);
      expect(dstDocRef.update).toHaveBeenCalledTimes(1);
      expect(dstDocRef.update).toHaveBeenCalledWith(
        new admin.firestore.FieldPath("createdBy"), admin.firestore.FieldValue.delete());
      expect(dstDocRef.set).not.toHaveBeenCalled();
      expect(dbDoc.delete).not.toHaveBeenCalled();
    });

    it("should not create the document when deleting destProp of a missing document", async () => {
      (dbDoc.update as jest.Mock).mockRejectedValueOnce(Object.assign(new Error("No document to update"), {code: 5}));

      await indexUtils.distributeDoc({
        action: "delete",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id#createdBy",
      }, appVersion);
      expect(dbDoc.set).not.toHaveBeenCalled();
    });

    it("should buffer the removal when a batch is given", async () => {
      const ownBatch = BatchUtil.create();
      const removeFieldSpy = jest.spyOn(ownBatch, "removeField").mockResolvedValue();
      const batchSetSpy = jest.spyOn(ownBatch, "set");
      await indexUtils.distributeDoc({
        action: "delete",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id#createdBy",
      }, appVersion, ownBatch);
      expect(removeFieldSpy).toHaveBeenCalledWith(dbDoc, new admin.firestore.FieldPath("createdBy"));
      expect(batchSetSpy).not.toHaveBeenCalled();
      expect(dbDoc.update).not.toHaveBeenCalled();
      removeFieldSpy.mockRestore();
      batchSetSpy.mockRestore();
    });

    it.each([[true, 1], [false, 0]])("should only touch an existing document in a transaction (exists: %s)", async (exists, updates) => {
      const txn = {get: jest.fn(), set: jest.fn(), update: jest.fn(), delete: jest.fn()};
      (dbDoc.get as jest.Mock).mockResolvedValueOnce({exists});
      await indexUtils.distributeDoc({
        action: "delete",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id#createdBy",
      }, appVersion, undefined, txn as unknown as admin.firestore.Transaction);
      expect(txn.update).toHaveBeenCalledTimes(updates);
      expect(txn.set).not.toHaveBeenCalled();
    });

    it.each([[true, 1], [false, 0]])("should apply removal-only instructions in a transaction only if the document exists (%s)", async (exists, sets) => {
      const txn = {get: jest.fn(), set: jest.fn(), update: jest.fn(), delete: jest.fn()};
      (dbDoc.get as jest.Mock).mockResolvedValueOnce({exists});
      await indexUtils.distributeDoc({
        action: "merge",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id",
        instructions: {"@followers": "arr(-u1)"},
      }, appVersion, undefined, txn as unknown as admin.firestore.Transaction);
      expect(txn.set).toHaveBeenCalledTimes(sets);
    });
  });

  describe("array map destProp", () => {
    it("should create destProp", async () => {
      const logicResultDoc: LogicResultDoc = {
        action: "create",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id#followers[test-another-user]",
        doc: {name: "test-doc-name-updated"},
      };
      const expectedData = {
        "followers": {
          "test-another-user": logicResultDoc.doc,
        },
      };

      await indexUtils.distributeDoc(logicResultDoc, appVersion);
      expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
      expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");

      const dstDocRef = db.doc(logicResultDoc.dstPath);
      expect(dstDocRef.set).toHaveBeenCalledTimes(1);
      expect(dstDocRef.set).toHaveBeenCalledWith(expectedData, {merge: true});
    });

    it("should update destProp", async () => {
      const logicResultDoc: LogicResultDoc = {
        action: "merge",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id#followers[test-another-user]",
        doc: {name: "test-doc-name-updated"},
      };
      const expectedData = {
        "followers": {
          "test-another-user": {
            "name": "test-doc-name-updated",
          },
        },
      };

      await indexUtils.distributeDoc(logicResultDoc, appVersion);
      expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
      expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
      const dstDocRef = db.doc(logicResultDoc.dstPath);
      expect(dstDocRef.set).toHaveBeenCalledTimes(1);
      expect(dstDocRef.set).toHaveBeenCalledWith(expectedData, {merge: true});
    });

    it("should delete destProp", async () => {
      const logicResultDoc: LogicResultDoc = {
        action: "delete",
        priority: "normal",
        dstPath: "/users/test-user-id/documents/test-doc-id#followers[test-another-user]",
      };
      await indexUtils.distributeDoc(logicResultDoc, appVersion);
      expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
      expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
      const dstDocRef = db.doc(logicResultDoc.dstPath);
      expect(dstDocRef.update).toHaveBeenCalledTimes(1);
      expect(dstDocRef.update).toHaveBeenCalledWith(
        new admin.firestore.FieldPath("followers", "test-another-user"), admin.firestore.FieldValue.delete());
      expect(dstDocRef.set).not.toHaveBeenCalled();
      expect(dbDoc.delete).not.toHaveBeenCalled();
    });
  });
});

describe("distribute", () => {
  let dbSpy: jest.SpyInstance;
  let colSpy: jest.SpyInstance;
  let queueInstructionsSpy: jest.SpyInstance;
  let queueRunViewLogicsSpy: jest.SpyInstance;
  let dbDoc: admin.firestore.DocumentReference<admin.firestore.DocumentData>;
  const batch = BatchUtil.create();
  jest.spyOn(BatchUtil, "create").mockImplementation(() => batch);
  const appVersion = "1.0.0";

  beforeEach(() => {
    dbDoc = ({
      get: jest.fn().mockResolvedValue({exists: true, data: () => ({})}),
      set: jest.fn().mockResolvedValue({}),
      delete: jest.fn().mockResolvedValue({}),
      id: "test-doc-id",
    } as unknown) as admin.firestore.DocumentReference<admin.firestore.DocumentData>;
    dbSpy = jest.spyOn(admin.firestore(), "doc").mockReturnValue(dbDoc);
    colSpy = jest.spyOn(admin.firestore(), "collection").mockReturnValue({
      doc: jest.fn(() => dbDoc),
    } as any);
    queueInstructionsSpy = jest.spyOn(distribution, "queueInstructions").mockResolvedValue();
    queueRunViewLogicsSpy = jest.spyOn(viewLogics, "queueRunViewLogics").mockResolvedValue();
  });

  afterEach(() => {
    dbSpy.mockRestore();
    colSpy.mockRestore();
    queueInstructionsSpy.mockRestore();
    queueRunViewLogicsSpy.mockRestore();
  });

  it("should merge a document to dstPath and queue instructions", async () => {
    const batchSetSpy = jest.spyOn(batch, "set").mockResolvedValue(undefined);

    const userDocsByDstPath = new Map([[
      "/users/test-user-id/documents/test-doc-id",
      [{
        action: "merge",
        priority: "normal",
        doc: {name: "test-doc-name-updated"},
        instructions: {
          "count": "++",
          "score": "+5",
          "minusCount": "--",
          "minusScore": "-3",
        },
        dstPath: "/users/test-user-id/documents/test-doc-id",
      } as LogicResultDoc],
    ]]);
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
    await indexUtils.distributeFnNonTransactional(userDocsByDstPath, appVersion);

    expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
    expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
    expect(queueInstructionsSpy).toHaveBeenCalledTimes(1);
    expect(queueInstructionsSpy).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id", {
      "count": "++",
      "score": "+5",
      "minusCount": "--",
      "minusScore": "-3",
    });
    expect(batchSetSpy.mock.calls[0][1]).toEqual({
      "@id": "test-doc-id",
      "name": "test-doc-name-updated",
    });
    expect(batchSetSpy).toHaveBeenCalledTimes(1);
    batchSetSpy.mockRestore();
  });

  it("should delete a document at dstPath", async () => {
    const batchDeleteSpy = jest.spyOn(batch, "deleteDoc").mockResolvedValue(undefined);

    const userDocsByDstPath = new Map([[
      "/users/test-user-id/documents/test-doc-id",
      [{
        action: "delete",
        dstPath: "/users/test-user-id/documents/test-doc-id",
      } as LogicResultDoc],
    ]]);
    await indexUtils.distributeFnNonTransactional(userDocsByDstPath, appVersion);

    expect(admin.firestore().doc).toHaveBeenCalledTimes(1);
    expect(admin.firestore().doc).toHaveBeenCalledWith("/users/test-user-id/documents/test-doc-id");
    expect(batchDeleteSpy).toHaveBeenCalledTimes(1);
    batchDeleteSpy.mockRestore();
  });
});

describe("distributeFnNonTransactional with deletes", () => {
  it.each([[false, ["read", "write"]], [true, ["write"]]])(
    "should read deleted values before they are gone, unless it is view logic work (%s)", async (skipReturn, expected) => {
      const order: string[] = [];
      const fillSpy = jest.spyOn(viewLogics, "fillDeleteDocs").mockImplementation(async () => {
        order.push("read");
      });
      const batch = BatchUtil.create();
      const removeSpy = jest.spyOn(batch, "removeField").mockImplementation(async () => {
        order.push("write");
      });
      const createSpy = jest.spyOn(BatchUtil, "create").mockReturnValue(batch);
      const dstPath = "users/test-user-id#createdBy";
      await indexUtils.distributeFnNonTransactional(
        new Map([[dstPath, [{action: "delete", dstPath} as LogicResultDoc]]]), "1.0.0", skipReturn);
      expect(order).toEqual(expected);
      [fillSpy, removeSpy, createSpy].forEach((spy) => spy.mockRestore());
    });
});

describe("distributeLater", () => {
  let queueForDistributionLaterSpy: jest.SpyInstance;

  beforeEach(() => {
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
    queueForDistributionLaterSpy = jest.spyOn(distribution, "queueForDistributionLater").mockResolvedValue();
  });

  afterEach(() => {
    queueForDistributionLaterSpy.mockRestore();
  });

  it("should queue docs for distribution later", async () => {
    const doc1: LogicResultDoc = {
      action: "merge",
      priority: "normal",
      doc: {name: "test-doc-name-updated"},
      dstPath: "/users/test-user-id/documents/doc1",
    };
    const doc2: LogicResultDoc = {
      action: "merge",
      priority: "high",
      doc: {name: "test-doc-name-updated"},
      dstPath: "/users/test-user-id/documents/doc2",
    };
    const usersDocsByDstPath = new Map([
      ["/users/test-user-id/documents/doc1", [doc1]],
      ["/users/test-user-id/documents/doc2", [doc2]],
    ]);
    const targetVersion = "1.0.0";
    const appVersion = "1.0.0";
    await indexUtils.distributeLater(usersDocsByDstPath, appVersion, targetVersion);

    expect(queueForDistributionLaterSpy).toHaveBeenCalledTimes(1);
    expect(queueForDistributionLaterSpy).toHaveBeenCalledWith(appVersion, targetVersion, doc1, doc2);
  });
});

describe("validateForm", () => {
  beforeEach(() => {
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
  });
  const targetVersion = "2.5";
  const entity = "user";

  it("should call the appropriate version of validator", async () => {
    const userValidation = jest.fn().mockResolvedValue({});
    const userValidationV2 = jest.fn().mockResolvedValue({});
    const userValidationV3 = jest.fn().mockResolvedValue({});
    const feedValidation = jest.fn().mockResolvedValue({});
    const feedValidationV2 = jest.fn().mockResolvedValue({});

    const validatorConfigs: ValidatorConfig[] = [
      {
        entity: Entity.User,
        validatorFn: userValidation,
        version: "01",
      },
      {
        entity: Entity.User,
        validatorFn: userValidationV2,
        version: "02.04.06",
      },
      {
        entity: Entity.User,
        validatorFn: userValidationV3,
        version: "03",
      },
      {
        entity: Entity.Feed,
        validatorFn: feedValidation,
        version: "01",
      },
      {
        entity: Entity.Feed,
        validatorFn: feedValidationV2,
        version: "02.04.06",
      },
    ];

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

    const document = {
      name: "John Doe",
      email: "johndoe@example.com",
      password: "abc123",
    };

    await indexUtils.validateForm(entity, document, targetVersion);
    expect(userValidation).not.toHaveBeenCalled();
    expect(userValidationV2).toHaveBeenCalledTimes(1);
    expect(userValidationV3).not.toHaveBeenCalled();
    expect(feedValidation).not.toHaveBeenCalled();
    expect(feedValidationV2).not.toHaveBeenCalled();
  });

  it("returns an object with empty validationResult when document is valid", async () => {
    const document = {
      name: "John Doe",
      email: "johndoe@example.com",
      password: "abc123",
    };
    const [hasValidationError, validationResult] = await indexUtils.validateForm(entity, document, targetVersion);
    expect(hasValidationError).toBe(false);
    expect(validationResult).toEqual({});
  });

  it("returns an object with validation errors when document is invalid", async () => {
    const document = {
      name: "",
      email: "johndoe@example.com",
      password: "abc",
    };
    const [hasValidationError, validationResult] = await indexUtils.validateForm(entity, document, targetVersion);
    expect(hasValidationError).toBe(true);
    expect(validationResult).toEqual({name: ["Name is required"]});
  });

  it("should be bounded by targetVersion (data version) even if appVersion is higher", async () => {
    const userValidationV1 = jest.fn().mockResolvedValue({});
    const userValidationV2 = jest.fn().mockResolvedValue({});

    const validatorConfigs: ValidatorConfig[] = [
      {
        entity: Entity.User,
        validatorFn: userValidationV1,
        version: "1.0.0",
      },
      {
        entity: Entity.User,
        validatorFn: userValidationV2,
        version: "2.0.0",
      },
    ];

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

    const document = {
      name: "John Doe",
    };

    // targetVersion is 1.0.0, even if app is 2.0.0
    await indexUtils.validateForm(entity, document, "1.0.0");
    expect(userValidationV1).toHaveBeenCalled();
    expect(userValidationV2).not.toHaveBeenCalled();
  });
});

describe("getSecurityFn", () => {
  it("should return the appropriate version of security function", async () => {
    const userSecurityFn = jest.fn().mockResolvedValue({});
    const userSecurityFnV2 = jest.fn().mockResolvedValue({
      status: "allowed",
    });
    const userSecurityFnV3 = jest.fn().mockResolvedValue({});
    const feedSecurityFn = jest.fn().mockResolvedValue({});
    const feedSecurityFnV2 = jest.fn().mockResolvedValue({});

    const targetVersion = "2.5";
    const entity = "user";

    const securityConfigs: SecurityConfig[] = [
      {
        entity: Entity.User,
        securityFn: userSecurityFn,
        version: "01",
      },
      {
        entity: Entity.User,
        securityFn: userSecurityFnV2,
        version: "02.04.06",
      },
      {
        entity: Entity.User,
        securityFn: userSecurityFnV3,
        version: "03",
      },
      {
        entity: Entity.Feed,
        securityFn: feedSecurityFn,
        version: "01",
      },
      {
        entity: Entity.Feed,
        securityFn: feedSecurityFnV2,
        version: "02.04.06",
      },
    ];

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

    const result = await indexUtils.getSecurityFn(entity, targetVersion);
    expect(result).toEqual(userSecurityFnV2);
  });

  it("should be bounded by targetVersion even if appVersion is higher", async () => {
    const userSecurityV1 = jest.fn().mockResolvedValue({status: "allowed"});
    const userSecurityV2 = jest.fn().mockResolvedValue({status: "allowed"});

    const securityConfigs: SecurityConfig[] = [
      {
        entity: Entity.User,
        securityFn: userSecurityV1,
        version: "1.0.0",
      },
      {
        entity: Entity.User,
        securityFn: userSecurityV2,
        version: "2.0.0",
      },
    ];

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

    const entity = "user";
    // targetVersion is 1.0.0, even if app is 2.0.0
    const result = await indexUtils.getSecurityFn(entity, "1.0.0");
    expect(result).toEqual(userSecurityV1);
  });
});

describe("getFormModifiedFields", () => {
  it("should return an empty object when there are no form fields", () => {
    const document = {name: "John Doe", age: 30};
    const modifiedFields = indexUtils.getFormModifiedFields({}, document);
    expect(modifiedFields).toEqual({});
  });

  it("should return an array of modified form fields", () => {
    const document = {
      "name": "John Doe",
      "age": 30,
    };
    const modifiedFields = indexUtils.getFormModifiedFields({
      "name": "Jane Doe",
      "address": "123 Main St",
      "@status": "submit",
    }, document);
    expect(modifiedFields).toEqual({name: "Jane Doe", address: "123 Main St"});
  });
});

describe("delayFormSubmissionAndCheckIfCancelled", () => {
  test("should delay form submission for 500 ms and not cancel form submission", async () => {
    const delay = 500;
    const formResponseRef = {
      update: jest.fn(),
      get: jest.fn().mockResolvedValue({
        val: () => ({"@form": {"@status": "delay"}}),
      }),
    };
    const cancelFormSubmission = await indexUtils.delayFormSubmissionAndCheckIfCancelled(delay, formResponseRef as any);
    expect(cancelFormSubmission).toBe(false);
    expect(formResponseRef.update).toHaveBeenCalledTimes(1);
    expect(formResponseRef.update).toHaveBeenCalledWith({"@status": "delay"});
    expect(formResponseRef.get).toHaveBeenCalledTimes(1);
    expect(formResponseRef.get).toHaveBeenCalledWith();
  });

  test("should delay form submission for 2000 ms and cancel form submission", async () => {
    const delay = 2000;
    const formResponseRef = {
      update: jest.fn(),
      get: jest.fn().mockResolvedValue({
        val: () => ({"@status": "cancel"}),
      }),
    };
    const cancelFormSubmission = await indexUtils.delayFormSubmissionAndCheckIfCancelled(delay, formResponseRef as any);
    expect(cancelFormSubmission).toBe(true);
    expect(formResponseRef.update).toHaveBeenCalledTimes(1);
    expect(formResponseRef.update).toHaveBeenCalledWith({"@status": "delay"});
    expect(formResponseRef.get).toHaveBeenCalledTimes(1);
    expect(formResponseRef.get).toHaveBeenCalledWith();
  });
});

describe("groupDocsByTargetDocPath", () => {
  initializeEmberFlow({
    projectConfig,
    admin,
    dbStructure,
    Entity,
    securityConfigs: [],
    validatorConfigs: [],
    logicConfigs: [],
    patchLogicConfigs: [],
  });
  const docsByDstPath = new Map<string, LogicResultDoc[]>([
    ["users/user123/document1", [{action: "merge", priority: "normal", dstPath: "users/user123/document1", doc: {field1: "value1", field2: "value2"}}]],
    ["users/user123/document1/threads/thread1", [{action: "merge", priority: "normal", dstPath: "users/user123/document1/threads/thread1", doc: {field3: "value3", field6: "value6"}}]],
    ["users/user123/document1/messages/message1", [{action: "merge", priority: "normal", dstPath: "users/user123/document1/messages/message1", doc: {field4: "value4"}}]],
    ["users/user123/document1/images/image1", [{action: "merge", priority: "low", dstPath: "users/user123/document1/images/image1", doc: {field7: "value7"}}]],
    ["othercollection/document2", [{action: "merge", priority: "normal", dstPath: "othercollection/document2", doc: {field5: "value5"}}]],
    ["othercollection/document3", [{action: "delete", priority: "normal", dstPath: "othercollection/document3"}]],
  ]);

  it("should group documents by docPath", () => {
    const docPath = "users/user123/document1";
    const expectedResults = {
      docsByDocPath: new Map<string, LogicResultDoc[]>([
        ["users/user123/document1", [{action: "merge", priority: "normal", dstPath: "users/user123/document1", doc: {field1: "value1", field2: "value2"}}]],
        ["users/user123/document1/threads/thread1", [{action: "merge", priority: "normal", dstPath: "users/user123/document1/threads/thread1", doc: {field3: "value3", field6: "value6"}}]],
        ["users/user123/document1/messages/message1", [{action: "merge", priority: "normal", dstPath: "users/user123/document1/messages/message1", doc: {field4: "value4"}}]],
        ["users/user123/document1/images/image1", [{action: "merge", priority: "low", dstPath: "users/user123/document1/images/image1", doc: {field7: "value7"}}]],
      ]),
      otherDocsByDocPath: new Map<string, LogicResultDoc[]>([
        ["othercollection/document2", [{action: "merge", priority: "normal", dstPath: "othercollection/document2", doc: {field5: "value5"}}]],
        ["othercollection/document3", [{action: "delete", priority: "normal", dstPath: "othercollection/document3"}]],
      ]),
    };

    const results = indexUtils.groupDocsByTargetDocPath(docsByDstPath, docPath);
    expect(results).toEqual(expectedResults);
  });
});

describe("runBusinessLogics", () => {
  const actionType = "create";
  const formModifiedFields = {field1: "value1", field2: "value2"};
  const entity = "user";
  const user = {
    id: "user123",
    name: "John Doe",
  };
  const action:Action = {
    user,
    eventContext: {
      id: "123",
      uid: "user123",
      docId: "document123",
      formId: "form123",
      docPath: "users/user123",
      entity,
    },
    actionType,
    document: {
      "field1": "value1",
      "field2": "value2",
      "field3": "value3",
    },
    status: "processing",
    timeCreated: firestore.Timestamp.now(),
    modifiedFields: formModifiedFields,
    metadata: {},
    appVersion: "1.0.0",
  };

  let distributeFn: jest.Mock;
  let logicFn1: jest.Mock;
  let logicFn2: jest.Mock;
  let logicFn3: jest.Mock;
  let logicFn4: jest.Mock;
  let logicFn5: jest.Mock;
  let logicFn6: jest.Mock;
  let logicFn7: jest.Mock;
  // Logics receive a wrapper that tracks aborted transactional reads.
  const trackedTxnGet = expect.objectContaining({get: expect.any(Function)});

  let dbSpy: jest.SpyInstance;
  let actionRef: DocumentReference;

  beforeEach(() => {
    distributeFn = jest.fn();
    logicFn1 = jest.fn().mockResolvedValue({status: "finished"});
    logicFn2 = jest.fn().mockResolvedValue({status: "finished"});
    logicFn3 = jest.fn().mockResolvedValue({status: "error", message: "Error message"});
    logicFn4 = jest.fn().mockResolvedValue({status: "finished"});
    logicFn5 = jest.fn().mockResolvedValue({status: "finished"});
    logicFn6 = jest.fn().mockResolvedValue({status: "finished"});
    logicFn7 = jest.fn().mockResolvedValue({status: "finished"});

    const dbDoc = ({
      get: jest.fn().mockResolvedValue({
        data: jest.fn().mockReturnValue({
          maxLogicResultPages: 10,
        }),
      }),
    } as unknown) as admin.firestore.DocumentReference<admin.firestore.DocumentData>;
    dbSpy = jest.spyOn(admin.firestore(), "doc").mockReturnValue(dbDoc);

    const setActionMock = jest.fn().mockResolvedValue({
      update: jest.fn(),
    });

    const updateActionMock = jest.fn().mockResolvedValue({
      update: jest.fn(),
    });

    actionRef = {
      set: setActionMock,
      update: updateActionMock,
    } as any as DocumentReference;

    jest.spyOn(_mockable, "initActionRef").mockReturnValue(actionRef);
  });

  afterEach(() => {
    // Cleanup
    logicFn1.mockRestore();
    logicFn2.mockRestore();
    logicFn3.mockRestore();
    distributeFn.mockRestore();
    dbSpy.mockRestore();
  });

  it("should filter out logics based on appVersion and obsolete version", async () => {
    const appVersion = "1";
    const logics: LogicConfig[] = [
      {
        name: "Test Logic 1",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["user"],
        logicFn: logicFn1,
        version: "1",
      },
      {
        name: "Test Logic 2",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["user"],
        logicFn: logicFn2,
        version: "2", // Higher than appVersion
      },
      {
        name: "Test Logic 3",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["user"],
        logicFn: logicFn3,
        version: "1",
        obsoleteAfterVersion: "0", // Obsolete before appVersion
      },
      {
        name: "Test Logic 4",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["user"],
        logicFn: logicFn4,
        version: "1",
        obsoleteStartingFromVersion: "1", // Obsolete starting from appVersion
      },
      {
        name: "Test Logic 5",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["user"],
        logicFn: logicFn5,
        version: "1",
        obsoleteStartingFromVersion: "2", // Obsolete after appVersion
      },
    ];

    initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: logics,
      patchLogicConfigs,
    });

    const txnGet: TxnGet = {get: jest.fn()} as any;
    const {logicResults} = await indexUtils.runBusinessLogics(txnGet, action, appVersion);

    expect(logicResults.length).toBe(2);
    expect(logicResults.some((r) => r.name === "Test Logic 1")).toBe(true);
    expect(logicResults.some((r) => r.name === "Test Logic 5")).toBe(true);
    expect(logicResults.some((r) => r.name === "Test Logic 2")).toBe(false);
    expect(logicResults.some((r) => r.name === "Test Logic 3")).toBe(false);
    expect(logicResults.some((r) => r.name === "Test Logic 4")).toBe(false);
  });

  it("should prioritize obsoleteStartingFromVersion over obsoleteAfterVersion", async () => {
    const appVersion = "1";
    const logics: LogicConfig[] = [
      {
        name: "Test Logic 1",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["user"],
        logicFn: logicFn1,
        version: "1",
        obsoleteAfterVersion: "2", // Would not be obsolete
        obsoleteStartingFromVersion: "1", // Is obsolete
      },
    ];

    initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: logics,
      patchLogicConfigs,
    });

    const txnGet: TxnGet = {get: jest.fn()} as any;
    const result = await indexUtils.runBusinessLogics(txnGet, action, appVersion);

    expect(result.logicResults.length).toBe(0);
  });

  it("should call all matching logics then pass their results to distributeFn", async () => {
    const logics: LogicConfig[] = [
      {
        name: "Logic 1",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["user"],
        logicFn: logicFn1,
        version: "1",
      },
      {
        name: "Logic 2",
        actionTypes: "all",
        modifiedFields: ["field2"],
        entities: ["user"],
        logicFn: logicFn2,
        version: "1",
      },
      {
        name: "Logic 3",
        actionTypes: ["delete"],
        modifiedFields: ["field3"],
        entities: ["user"],
        logicFn: logicFn3,
        version: "1",
      },
    ];
    initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: logics,
      patchLogicConfigs,
    });
    const runStatus = await indexUtils.runBusinessLogics(txnGet, action, "2");

    expect(logicFn1).toHaveBeenCalledWith(trackedTxnGet, action, new Map());
    expect(logicFn2).toHaveBeenCalledWith(trackedTxnGet, action, new Map());
    expect(logicFn3).not.toHaveBeenCalled();
    expect(runStatus).toEqual({
      status: "done",
      logicResults: [{
        name: "Logic 1",
        status: "finished",
        version: "1",
        execTime: expect.any(Number),
        timeFinished: expect.any(Timestamp),
      }, {
        name: "Logic 2",
        status: "finished",
        version: "1",
        execTime: expect.any(Number),
        timeFinished: expect.any(Timestamp),
      }],
    });
  });

  it("should call all matching logics with passing addtnlFilters then pass their results " +
    "to distributeFn", async () => {
    const logics: LogicConfig[] = [
      {
        name: "Logic 4",
        actionTypes: ["create"],
        modifiedFields: ["shouldRun"],
        entities: ["user"],
        logicFn: logicFn4,
        addtlFilterFn(_, modifiedFields) {
          return modifiedFields.shouldRun;
        },
        version: "1",
      },
      {
        name: "Logic 5",
        actionTypes: ["create"],
        modifiedFields: ["shouldRun"],
        entities: ["user"],
        logicFn: logicFn5,
        addtlFilterFn(_, modifiedFields) {
          return !modifiedFields.shouldRun;
        },
        version: "1",
      },
      {
        name: "Logic 6",
        actionTypes: ["update"],
        modifiedFields: ["shouldRun"],
        entities: ["user"],
        logicFn: logicFn6,
        addtlFilterFn(_, modifiedFields) {
          return modifiedFields.shouldRun;
        },
        version: "1",
      },
      {
        name: "Logic 7",
        actionTypes: ["create"],
        modifiedFields: ["all"],
        entities: ["user"],
        logicFn: logicFn7,
        addtlFilterFn(actionType, modifiedFields, document, entity, metadata) {
          return metadata.version === "2.0";
        },
        version: "1",
      },
    ];
    initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: logics,
      patchLogicConfigs: [],
    });
    const newAction = {
      ...action,
      modifiedFields: {
        shouldRun: true,
      },
    };
    const runStatus = await indexUtils.runBusinessLogics(txnGet, newAction, "1");

    expect(logicFn4).toHaveBeenCalledWith(trackedTxnGet, newAction, new Map());
    expect(logicFn5).not.toHaveBeenCalled();
    expect(logicFn6).not.toHaveBeenCalled();
    expect(logicFn7).not.toHaveBeenCalled();
    expect(runStatus).toEqual({
      status: "done",
      logicResults: [{
        name: "Logic 4",
        version: "1",
        status: "finished",
        execTime: expect.any(Number),
        timeFinished: expect.any(Timestamp),
      }],
    });
  });

  it("should call all matching logics nearest to the target version then pass their results " +
    "to distributeFn", async () => {
    const logicFn1 = jest.fn().mockResolvedValue({status: "finished"});
    const logicFn1V2 = jest.fn().mockResolvedValue({status: "finished"});
    const logicFn1V3 = jest.fn().mockResolvedValue({status: "finished"});
    const logicFn2 = jest.fn().mockResolvedValue({status: "finished"});
    const logicFn2V2 = jest.fn().mockResolvedValue({status: "finished"});
    const logicFn3 = jest.fn().mockResolvedValue({status: "finished"});
    const logicFn3V2 = jest.fn().mockResolvedValue({status: "error", message: "Error message"});
    const logicFn4V2 = jest.fn().mockResolvedValue({status: "finished"});
    const logicFn5V2 = jest.fn().mockResolvedValue({status: "finished"});

    const logics: LogicConfig[] = [
      {
        name: "Logic1",
        actionTypes: ["create"],
        modifiedFields: "all",
        entities: ["user"],
        logicFn: logicFn1,
        version: "1.2.3",
      },
      {
        name: "Logic1",
        actionTypes: ["create"],
        modifiedFields: "all",
        entities: ["user"],
        logicFn: logicFn1V2,
        version: "2.4.6",
      },
      {
        name: "Logic1",
        actionTypes: ["update"],
        modifiedFields: "all",
        entities: ["user"],
        logicFn: logicFn1V3,
        version: "3.0.0",
      },
      {
        name: "Logic2",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["user"],
        logicFn: logicFn2,
        version: "1.2.3",
      },
      {
        name: "Logic2",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["user"],
        logicFn: logicFn2V2,
        version: "2.4.6",
      },
      {
        name: "Logic3",
        actionTypes: ["update"],
        modifiedFields: ["field2"],
        entities: ["user"],
        logicFn: logicFn3,
        version: "1.2.3",
      },
      {
        name: "Logic3",
        actionTypes: ["update"],
        modifiedFields: ["field2"],
        entities: ["user"],
        logicFn: logicFn3V2,
        version: "2.4.6",
      },
      {
        name: "Logic4",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["user"],
        logicFn: logicFn4V2,
        version: "2.4.6",
        obsoleteAfterVersion: "2.5.0",
      },
      {
        name: "Logic5",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["user"],
        logicFn: logicFn5V2,
        version: "1.0.0",
        obsoleteAfterVersion: "2.4.9",
      },
    ];
    initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: logics,
      patchLogicConfigs: [],
    });
    const newAction = {
      ...action,
      modifiedFields: {
        field1: true,
      },
    };
    const targetVersion = "2.5";
    const runStatus = await indexUtils.runBusinessLogics(txnGet, newAction, targetVersion);

    expect(logicFn1).not.toHaveBeenCalled(); // old logic
    expect(logicFn1V2).toHaveBeenCalledWith(trackedTxnGet, newAction, new Map());
    expect(logicFn1V3).not.toHaveBeenCalled(); // ahead the target version
    expect(logicFn2).not.toHaveBeenCalled(); // old logic
    expect(logicFn2V2).toHaveBeenCalledWith(trackedTxnGet, newAction, new Map());
    expect(logicFn3).not.toHaveBeenCalled(); // unmatched modifiedFields
    expect(logicFn3V2).not.toHaveBeenCalled(); // unmatched modifiedFields
    expect(logicFn4V2).toHaveBeenCalledWith(trackedTxnGet, newAction, new Map());
    expect(logicFn5V2).not.toHaveBeenCalled(); // target version passed the obsoleteAfterVersion
    expect(runStatus).toEqual({
      status: "done",
      logicResults: [{
        name: "Logic1",
        status: "finished",
        execTime: expect.any(Number),
        timeFinished: expect.any(Timestamp),
        version: "2.4.6",
      }, {
        name: "Logic2",
        status: "finished",
        execTime: expect.any(Number),
        timeFinished: expect.any(Timestamp),
        version: "2.4.6",
      }, {
        name: "Logic4",
        status: "finished",
        execTime: expect.any(Number),
        timeFinished: expect.any(Timestamp),
        version: "2.4.6",
      }],
    });
  });

  it("should not call any logic when no matching logics are found but distributeFn should still be " +
    "called", async () => {
    const logics: LogicConfig[] = [
      {
        name: "Logic 1",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["customentity"],
        logicFn: logicFn1,
        version: "1",
      },
      {
        name: "Logic 2",
        actionTypes: ["update"],
        modifiedFields: ["field2"],
        entities: ["customentity"],
        logicFn: logicFn2,
        version: "1",
      },
      {
        name: "Logic 3",
        actionTypes: ["delete"],
        modifiedFields: ["field3"],
        entities: ["customentity"],
        logicFn: logicFn3,
        version: "1",
      },
    ];
    initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: logics,
      patchLogicConfigs: [],
    });
    const runStatus = await indexUtils.runBusinessLogics(txnGet, action, "1");

    expect(logicFn1).not.toHaveBeenCalled();
    expect(logicFn2).not.toHaveBeenCalled();
    expect(logicFn3).not.toHaveBeenCalled();
    expect(runStatus).toEqual({
      status: "no-matching-logics",
      logicResults: [],
    });
  });

  it("should pass data from previous logic to the next logic via shared map", async () => {
    const expectedSharedMap = new Map<string, any>();
    expectedSharedMap.set("another-document-id", {
      "@id": "another-document-id",
      "title": "Another Document Title",
    });
    expectedSharedMap.set("test-document-id", {
      "@id": "test-document-id",
      "title": "Test Document Title",
    });
    logicFn2.mockImplementation((txnGet, action, sharedMap) => {
      sharedMap.set("another-document-id", expectedSharedMap.get("another-document-id"));
      return {status: "finished"};
    });
    logicFn3.mockImplementation((txnGet, action, sharedMap) => {
      sharedMap.set("test-document-id", expectedSharedMap.get("test-document-id"));
      return {status: "finished"};
    });
    const logics: LogicConfig[] = [
      {
        name: "Logic 1",
        actionTypes: ["create"],
        modifiedFields: ["field1"],
        entities: ["user"],
        logicFn: logicFn1,
        version: "1",
      },
      {
        name: "Logic 2",
        actionTypes: "all",
        modifiedFields: ["field2"],
        entities: ["user"],
        logicFn: logicFn2,
        version: "1",
      },
      {
        name: "Logic 3",
        actionTypes: ["create"],
        modifiedFields: ["field2"],
        entities: ["user"],
        logicFn: logicFn3,
        version: "1",
      },
    ];
    initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: logics,
      patchLogicConfigs: [],
    });
    const runStatus = await indexUtils.runBusinessLogics(txnGet, action, "1");

    expect(logicFn1).toHaveBeenCalledWith(trackedTxnGet, action, expectedSharedMap);
    expect(logicFn2).toHaveBeenCalledWith(trackedTxnGet, action, expectedSharedMap);
    expect(logicFn3).toHaveBeenCalledWith(trackedTxnGet, action, expectedSharedMap);

    expect(runStatus.status).toEqual("done");

    const logicResults = runStatus.logicResults;
    expect(logicResults.length).toEqual(3);
    expect(logicResults[0].status).toEqual("finished");
    expect(logicResults[1].status).toEqual("finished");
    expect(logicResults[2].status).toEqual("finished");
  });
});

describe("expandConsolidateAndGroupByDstPath", () => {
  let dbSpy: jest.SpyInstance;
  let consoleWarnSpy: jest.SpyInstance;
  let consoleErrorSpy: jest.SpyInstance;

  const games = [
    {
      "@id": "game1Id",
      "name": "Game 1",
    },
    {
      "@id": "game2Id",
      "name": "Game 2",
    },
  ];
  const friend = {
    "@id": "friendId",
    "name": "Friend Name",
    "games": games.length,
  };

  beforeEach(() => {
    const dbDoc = (path: string) => {
      const pathArray = path.split("/");
      const docId = pathArray[pathArray.length - 1];
      return {
        get: jest.fn().mockResolvedValue({
          exists: true,
          data: () => (
            docId === "123" ? friend :
              docId === "1" ? games[0] :
                docId === "2" ? games[1] :
                  {}
          ),
        }),
      } as unknown as admin.firestore.DocumentReference<admin.firestore.DocumentData>;
    };
    dbSpy = jest.spyOn(admin.firestore(), "doc").mockImplementation((path) => {
      return dbDoc(path);
    });

    // Mock console.warn
    consoleWarnSpy = jest.spyOn(console, "warn").mockImplementation(jest.fn());
    consoleErrorSpy = jest.spyOn(console, "error").mockImplementation(jest.fn());

    // Clear the mock before each test
    (expandAndGroupDocPathsByEntity as jest.Mock).mockClear();

    // Mock expandAndGroupDocPathsByEntity to return sample grouped paths
    (expandAndGroupDocPathsByEntity as jest.Mock).mockResolvedValueOnce({
      [Entity.User]: [
        "users/123/friends/123",
        "users/123/friends/123/games/1",
        "users/123/friends/123/games/2",
      ],
    });
  });

  afterEach(() => {
    // Cleanup
    dbSpy.mockRestore();
    consoleWarnSpy.mockRestore();
    consoleErrorSpy.mockRestore();
  });

  it("should consolidate logic results documents correctly", async () => {
    // Arrange
    const logicResults: LogicResult[] = [
      {
        name: "logic 1",
        timeFinished: firestore.Timestamp.now(),
        status: "finished",
        documents: [
          {action: "create", priority: "normal", dstPath: "path8/doc8", doc: {field1: "value1"},
            instructions: {numberField: "-23", arrayField: "arr(+entry2)", toBeDeleted: "+24"},
          },
          {action: "merge", priority: "normal", dstPath: "path1/doc1", doc: {field1: "value1"}},
          {action: "merge", priority: "normal", dstPath: "path11/doc11", doc: {field3: "value3"}},
        ],
      },
      {
        name: "logic 2",
        timeFinished: firestore.Timestamp.now(),
        status: "finished",
        documents: [
          {action: "merge", priority: "normal", dstPath: "path8/doc8", doc: {field3: "value3"},
            instructions: {numberField: "+25", arrayField: "arr(-entry1)", toBeDeleted: "del"}},
          {action: "merge", priority: "normal", dstPath: "path1/doc1", doc: {field1: "value1a"}},
          {action: "merge", priority: "normal", dstPath: "path1/doc1", doc: {field3: "value3"}},
          {action: "copy", priority: "normal", srcPath: "path3/doc3", dstPath: "path4/doc4"},
          {action: "merge", priority: "normal", dstPath: "path2/doc2", doc: {field4: "value4"}},
          {action: "merge", priority: "normal", dstPath: "path7/doc7", doc: {field6: "value7"}},
          {action: "create", priority: "normal", dstPath: "path10/doc10", doc: {field10: "value10"}},
        ],
      },
      {
        name: "logic 3",
        timeFinished: firestore.Timestamp.now(),
        status: "finished",
        documents: [
          {action: "copy", priority: "normal", srcPath: "path5/doc5", dstPath: "path6/doc6"},
          {action: "delete", priority: "normal", dstPath: "path7/doc7"},
          {action: "delete", priority: "normal", dstPath: "path7/doc7"},
          {action: "copy", priority: "normal", srcPath: "path3/doc3", dstPath: "path4/doc4"},
          {action: "create", priority: "normal", dstPath: "path9/doc9"},
          {action: "create", priority: "normal", dstPath: "path10/doc10"},
        ],
      },
      {
        name: "logic 4",
        timeFinished: firestore.Timestamp.now(),
        status: "finished",
        documents: [
          {action: "delete", priority: "normal", dstPath: "path2/doc2"},
          {action: "copy", priority: "normal", srcPath: "path3/doc3", dstPath: "path7/doc7"},
          {action: "merge", priority: "normal", dstPath: "path9/doc9", doc: {field9: "value9"}},
          {action: "merge", priority: "normal", dstPath: "path11/doc11", doc: {field1: "value1"}},
        ],
      },
    ];

    // Act
    const logicResultDocs = logicResults.map((logicResult) => logicResult.documents).flat();
    const result = await indexUtils.expandConsolidateAndGroupByDstPath(logicResultDocs);

    // Assert
    const expectedResult = new Map<string, LogicResultDoc[]>([
      ["path1/doc1", [{action: "merge", priority: "normal", dstPath: "path1/doc1", doc: {field1: "value1a", field3: "value3"}}]],
      ["path2/doc2", [{action: "delete", priority: "normal", dstPath: "path2/doc2"}]],
      ["path4/doc4", [{action: "merge", priority: "normal", dstPath: "path4/doc4", doc: {}}]],
      ["path7/doc7", [{action: "delete", priority: "normal", dstPath: "path7/doc7"}]],
      ["path6/doc6", [{action: "merge", priority: "normal", dstPath: "path6/doc6", doc: {}}]],
      ["path8/doc8", [{action: "create", priority: "normal", dstPath: "path8/doc8", doc: {field1: "value1", field3: "value3"},
        instructions: {numberField: "+2", arrayField: "arr(+entry2,-entry1)", toBeDeleted: "del"}}]],
      ["path9/doc9", [{action: "create", priority: "normal", dstPath: "path9/doc9", doc: {field9: "value9"}}]],
      ["path10/doc10", [{action: "create", priority: "normal", dstPath: "path10/doc10", doc: {field10: "value10"}}]],
      ["path11/doc11", [{action: "merge", priority: "normal", dstPath: "path11/doc11", doc: {field3: "value3", field1: "value1"}}]],
    ]);

    expect(result).toEqual(expectedResult);

    // Verify that console.warn was called
    expect(consoleWarnSpy).toHaveBeenCalledTimes(5);
    expect(consoleWarnSpy.mock.calls[0][0]).toBe("Overwriting key \"field1\" in doc for dstPath \"path1/doc1\"");
    expect(consoleWarnSpy.mock.calls[1][0]).toBe("Action merge for dstPath \"path7/doc7\" is being overwritten by action \"delete\"");
    expect(consoleWarnSpy.mock.calls[2][0]).toBe("Action delete for dstPath \"path7/doc7\" is being overwritten by action \"delete\"");
    expect(consoleWarnSpy.mock.calls[3][0]).toBe("Action merge for dstPath \"path2/doc2\" is being overwritten by action \"delete\"");
    expect(consoleWarnSpy.mock.calls[4][0]).toBe("Action merge ignored because a \"delete\" for dstPath \"path7/doc7\" already exists");
  });


  it("should convert copy logic results documents to merge logic results", async () => {
    const logicResults: LogicResult[] = [
      {
        name: "logic 1",
        timeFinished: firestore.Timestamp.now(),
        status: "finished",
        documents: [
          {action: "copy", priority: "normal", srcPath: "users/123/friends/123/games/1", dstPath: "users/456/friends/123/games/1"},
          {action: "copy", priority: "normal", srcPath: "users/123/friends/123/games/2", dstPath: "users/456/friends/123/games/2"},
        ],
      },
      {
        name: "logic 2",
        timeFinished: firestore.Timestamp.now(),
        status: "finished",
        documents: [
          {action: "merge", priority: "normal", dstPath: "path1/doc1", doc: {field1: "value1a"}, instructions: {field2: "--"}},
        ],
      },
    ];

    // Act
    const logicResultDocs = logicResults.map((logicResult) => logicResult.documents).flat();
    const result = await indexUtils.expandConsolidateAndGroupByDstPath(logicResultDocs);

    // Assert
    const expectedResult = new Map<string, LogicResultDoc[]>([
      ["path1/doc1", [{
        action: "merge",
        priority: "normal",
        dstPath: "path1/doc1",
        doc: {field1: "value1a"},
        instructions: {field2: "--"},
      }]],
      ["users/456/friends/123/games/1", [{
        action: "merge",
        priority: "normal",
        doc: games[0],
        dstPath: "users/456/friends/123/games/1",
      }]],
      ["users/456/friends/123/games/2", [{
        action: "merge",
        priority: "normal",
        doc: games[1],
        dstPath: "users/456/friends/123/games/2",
      }]],
    ]);

    // Checks if "copy" is removed from the logic results
    expect([...result.values()].every((logicResultDocs) =>
      logicResultDocs.every((doc) => doc.action !== "copy")))
      .toBe(true);
    expect(result).toEqual(expectedResult);
  });
});

describe("runViewLogics", () => {
  // Define mock functions
  const viewLogicFn2 = jest.fn();
  const viewLogicFn1V2Point5 = jest.fn();
  const customViewLogicsConfig: ViewLogicConfig[] = [
    {
      name: "logic 1",
      entity: "user",
      actionTypes: ["merge", "delete"],
      modifiedFields: ["sampleField1", "sampleField2"],
      viewLogicFn: jest.fn(),
      version: "1.0.0",
    },
    {
      name: "logic 1",
      entity: "user",
      actionTypes: ["merge", "delete"],
      modifiedFields: ["sampleField1", "sampleField2"],
      viewLogicFn: jest.fn(),
      version: "2.0.0",
    },
    {
      name: "logic 1",
      entity: "user",
      actionTypes: ["merge", "delete"],
      modifiedFields: ["sampleField1", "sampleField2"],
      viewLogicFn: viewLogicFn1V2Point5,
      version: "2.5.0",
    },
    {
      name: "logic 1",
      entity: "user",
      actionTypes: ["merge", "delete"],
      modifiedFields: ["sampleField1", "sampleField2"],
      viewLogicFn: jest.fn(),
      version: "3.0.0",
    },
    {
      name: "logic 2",
      entity: "user",
      actionTypes: ["merge", "delete"],
      modifiedFields: ["sampleField3"],
      viewLogicFn: viewLogicFn2,
      version: "1.0.0",
    },
  ];

  beforeEach(() => {
    jest.spyOn(indexUtils._mockable, "getViewLogicConfigs").mockReturnValue(customViewLogicsConfig);
  });

  it("should run view logics properly", async () => {
    const targetVersion = "2.9.0";
    const appVersion = "1.0.0";
    const logicResult1: LogicResultDoc = {
      action: "merge" as LogicResultDocAction,
      priority: "normal",
      doc: {name: "value1", sampleField2: "value2"},
      dstPath: "users/user123",
    };
    const logicResult2: LogicResultDoc = {
      action: "delete" as LogicResultDocAction,
      priority: "normal",
      dstPath: "users/user124",
    };
    viewLogicFn1V2Point5.mockResolvedValue({});
    viewLogicFn2.mockResolvedValue({});

    const results1 = await runViewLogics(logicResult1, targetVersion, appVersion);
    const results2 = await runViewLogics(logicResult2, targetVersion, appVersion);
    const results = [...results1, ...results2];

    expect(viewLogicFn1V2Point5).toHaveBeenCalledTimes(2);
    expect(viewLogicFn1V2Point5.mock.calls[0][0]).toBe(logicResult1);
    expect(viewLogicFn1V2Point5.mock.calls[1][0]).toBe(logicResult2);
    expect(viewLogicFn2).toHaveBeenCalledTimes(1);
    expect(viewLogicFn2).toHaveBeenCalledWith(logicResult2, targetVersion, appVersion, undefined);
    expect(results).toHaveLength(3);
  });
});

describe("createMetricExecution", () => {
  let colSpy: jest.SpyInstance;
  let docMock: jest.Mock;
  let queueInstructionsSpy: jest.SpyInstance;
  let warnSpy: jest.SpyInstance;
  let setMock: jest.Mock;

  beforeEach(() => {
    setMock = jest.fn().mockResolvedValue({});
    warnSpy = jest.spyOn(console, "warn").mockImplementation();
    docMock = jest.fn().mockImplementation((doc: string) => {
      return {
        path: `@metrics/${doc}`,
        collection: jest.fn().mockReturnValue({
          doc: jest.fn().mockReturnValue({
            set: setMock,
          }),
        }),
      } as unknown as DocumentReference;
    });
    colSpy = jest.spyOn(admin.firestore(), "collection").mockReturnValue({
      doc: docMock,
    } as unknown as CollectionReference);
    queueInstructionsSpy = jest.spyOn(distribution, "queueInstructions").mockResolvedValue();
  });

  afterEach(() => {
    colSpy.mockRestore();
    docMock.mockRestore();
    queueInstructionsSpy.mockRestore();
    warnSpy.mockRestore();
  });

  it("should skip logic result when execTime is undefined", async () => {
    const logicResults: LogicResult[] = [];
    const logicResult = {
      name: "sampleLogicResult",
    } as LogicResult;
    logicResults.push(logicResult);

    const metricExecutions = convertLogicResultsToMetricExecutions(logicResults);
    await indexUtils._mockable.saveMetricExecution(metricExecutions);
    expect(colSpy).toHaveBeenCalledTimes(1);
    expect(colSpy).toHaveBeenCalledWith("@metrics");
    expect(warnSpy).toHaveBeenCalledTimes(1);
    expect(warnSpy).toHaveBeenCalledWith("No execTime found for logic sampleLogicResult");
    expect(docMock).not.toHaveBeenCalled();
    expect(setMock).not.toHaveBeenCalled();
    expect(queueInstructionsSpy).not.toHaveBeenCalled();
  });

  it("should queue logic result metrics", async () => {
    const logicResults: LogicResult[] = [];
    const logicResult1 = {
      name: "sampleLogicResult",
      execTime: 100,
    } as LogicResult;
    const logicResult2 = {
      name: "anotherLogicResult",
      execTime: 200,
    } as LogicResult;
    logicResults.push(logicResult1);
    logicResults.push(logicResult2);

    const metricExecutions = convertLogicResultsToMetricExecutions(logicResults);
    await indexUtils._mockable.saveMetricExecution(metricExecutions);
    expect(colSpy).toHaveBeenCalledTimes(1);
    expect(colSpy).toHaveBeenCalledWith("@metrics");
    expect(warnSpy).toHaveBeenCalledWith("anotherLogicResult took 200ms to execute");
    expect(docMock).toHaveBeenCalledTimes(2);
    expect(docMock).toHaveBeenNthCalledWith(1, "sampleLogicResult");
    expect(docMock).toHaveBeenNthCalledWith(2, "anotherLogicResult");
    expect(queueInstructionsSpy).toHaveBeenCalledTimes(2);
    expect(queueInstructionsSpy).toHaveBeenNthCalledWith(1,
      `@metrics/${logicResult1.name}`,
      {
        totalExecTime: `+${logicResult1.execTime}`,
        totalExecCount: "++",
      },
    );
    expect(queueInstructionsSpy).toHaveBeenNthCalledWith(2,
      `@metrics/${logicResult2.name}`,
      {
        totalExecTime: `+${logicResult2.execTime}`,
        totalExecCount: "++",
      },
    );
    expect(setMock).toHaveBeenCalledTimes(2);
    expect(setMock).toHaveBeenNthCalledWith(1, {
      execDate: expect.any(Timestamp),
      execTime: logicResult1.execTime,
    }, {merge: true});
    expect(setMock).toHaveBeenNthCalledWith(2, {
      execDate: expect.any(Timestamp),
      execTime: logicResult2.execTime,
    }, {merge: true});
  });
});

describe("createMetricComputation", () => {
  let colGetMock: jest.Mock;
  let setMock: jest.Mock;
  let getMock: jest.Mock;
  let streamMock: jest.Mock;
  const maxExecTime = 50.125;
  const minExecTime = 5.5;
  const jitterTime = maxExecTime - minExecTime;
  const execDates = {
    docs: [
      {
        data: () => ({
          execTime: 30.25,
        }),
      },
      {
        data: () => ({
          execTime: maxExecTime,
        }),
      },
      {
        data: () => ({
          execTime: minExecTime,
        }),
      },
      {
        data: () => ({
          execTime: 10,
        }),
      },
    ],
  };

  beforeEach(() => {
    setMock = jest.fn().mockResolvedValue({});
    getMock = jest.fn().mockResolvedValue(execDates);
    streamMock = jest.fn().mockImplementation(() => {
      const stream = new Readable({
        objectMode: true,
        read() {
          execDates.docs.forEach((doc) => this.push(doc));
          this.push(null);
        },
      });
      return stream;
    });
    colGetMock = jest.fn().mockResolvedValue({
      docs: [
        {
          id: "metricId",
          ref: {
            collection: jest.fn().mockReturnValue({
              where: jest.fn().mockReturnValue({
                get: getMock,
                stream: streamMock,
              }),
              doc: jest.fn().mockReturnValue({
                set: setMock,
              }),
            }),
          },
        },
      ],
    });

    jest.spyOn(admin.firestore(), "collection").mockReturnValue({
      get: colGetMock,
    } as any);
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  it("should log when there are no executions found", async () => {
    jest.spyOn(console, "info").mockImplementation();
    streamMock.mockImplementationOnce(() => {
      const stream = new Readable({
        objectMode: true,
        read() {
          this.push(null);
        },
      });
      return stream;
    });

    await createMetricComputation({} as ScheduledEvent);

    expect(console.info).toHaveBeenCalledWith("Creating metric computation");
    expect(admin.firestore().collection).toHaveBeenCalledTimes(1);
    expect(admin.firestore().collection).toHaveBeenCalledWith("@metrics");
    expect(colGetMock).toHaveBeenCalledTimes(1);
    expect(console.info).toHaveBeenCalledWith("No executions found for metricId");
    expect(setMock).not.toHaveBeenCalled();
  });

  it("should create metric computation", async () => {
    jest.spyOn(console, "info").mockImplementation();
    const execTimes = execDates.docs.map((doc) => doc.data().execTime);
    const totalExecTime = execTimes.reduce((a, b) => a + b, 0);
    const execCount = execTimes.length;
    const avgExecTime = totalExecTime / execCount;

    await createMetricComputation({} as ScheduledEvent);

    expect(console.info).toHaveBeenCalledWith("Creating metric computation");
    expect(admin.firestore().collection).toHaveBeenCalledTimes(1);
    expect(admin.firestore().collection).toHaveBeenCalledWith("@metrics");
    expect(colGetMock).toHaveBeenCalledTimes(1);
    expect(setMock).toHaveBeenCalledTimes(1);
    expect(setMock).toHaveBeenCalledWith({
      createdAt: expect.any(Timestamp),
      maxExecTime,
      minExecTime,
      totalExecTime,
      execCount,
      avgExecTime,
      jitterTime,
    }, {merge: true});
  });
});

describe("patchGroupDocs", () => {
  const collectionPath = "/users/user1/feeds";

  let docGetMock: jest.Mock;
  let docSetMock: jest.Mock;
  let colGetMock: jest.Mock;
  let limitMock: jest.Mock;
  let startAfterMock: jest.Mock;
  let orderByMock: jest.Mock;
  let batchUpdateMock: jest.Mock;
  let batchCommitMock: jest.Mock;
  let queueGroupPatchSpy: jest.SpyInstance;
  let runPatchLogicsSpy: jest.SpyInstance;

  function makeDoc(id: string, data: Record<string, any> = {}) {
    return {
      id,
      data: () => data,
      ref: {
        path: `${collectionPath.slice(1)}/${id}`,
        update: jest.fn(),
      },
    } as unknown as FirebaseFirestore.QueryDocumentSnapshot;
  }

  beforeEach(() => {
    initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: [],
      patchLogicConfigs: [],
    });

    docGetMock = jest.fn().mockResolvedValue({exists: false, data: () => undefined});
    docSetMock = jest.fn().mockResolvedValue({});
    jest.spyOn(admin.firestore(), "doc").mockReturnValue({
      get: docGetMock,
      set: docSetMock,
    } as unknown as admin.firestore.DocumentReference);

    colGetMock = jest.fn();
    limitMock = jest.fn().mockReturnValue({get: colGetMock});
    startAfterMock = jest.fn().mockReturnValue({limit: limitMock});
    orderByMock = jest.fn().mockReturnValue({limit: limitMock, startAfter: startAfterMock});
    jest.spyOn(admin.firestore(), "collection").mockReturnValue({
      orderBy: orderByMock,
    } as unknown as CollectionReference);

    batchUpdateMock = jest.fn();
    batchCommitMock = jest.fn().mockResolvedValue({});
    jest.spyOn(admin.firestore(), "batch").mockReturnValue({
      update: batchUpdateMock,
      commit: batchCommitMock,
    } as unknown as firestore.WriteBatch);

    queueGroupPatchSpy = jest.spyOn(distribution, "queueGroupPatch").mockResolvedValue();
    runPatchLogicsSpy = jest.spyOn(patchLogics, "runPatchLogics").mockResolvedValue();
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  it("marks the patch as completed and does not reschedule when there are no more docs", async () => {
    colGetMock.mockResolvedValue({empty: true, docs: []});

    await indexUtils.patchGroupDocs({collectionPath, patchType: "back-fill", backFillPatchName: "ancestor-ids"});

    expect(docSetMock).toHaveBeenCalledWith(expect.objectContaining({status: "completed"}), {merge: true});
    expect(queueGroupPatchSpy).not.toHaveBeenCalled();
  });

  it("skips processing entirely when the status is already completed", async () => {
    docGetMock.mockResolvedValue({exists: true, data: () => ({status: "completed"})});

    await indexUtils.patchGroupDocs({collectionPath, patchType: "back-fill", backFillPatchName: "ancestor-ids"});

    expect(admin.firestore().collection).not.toHaveBeenCalled();
    expect(queueGroupPatchSpy).not.toHaveBeenCalled();
  });

  it("processes and commits when the status is reset", async () => {
    docGetMock.mockResolvedValue({exists: true, data: () => ({status: "reset"})});
    const doc1 = makeDoc("feed1");
    colGetMock.mockResolvedValue({empty: false, docs: [doc1]});

    await indexUtils.patchGroupDocs({collectionPath, patchType: "back-fill", backFillPatchName: "ancestor-ids"});

    expect(admin.firestore().collection).toHaveBeenCalled();
    expect(batchCommitMock).toHaveBeenCalledTimes(1);
    expect(queueGroupPatchSpy).toHaveBeenCalled();
  });

  it("restarts from the first document and resets the count when the status is reset", async () => {
    docGetMock.mockResolvedValue({exists: true, data: () => ({status: "reset", count: 42, lastPatchedId: "feed3"})});
    const doc1 = makeDoc("feed1");
    colGetMock.mockResolvedValue({empty: false, docs: [doc1]});

    await indexUtils.patchGroupDocs({
      collectionPath,
      patchType: "back-fill",
      backFillPatchName: "ancestor-ids",
      lastPatchedId: "feed3",
    });

    // Cursor is ignored: no startAfter, so we scan from the very first document.
    expect(startAfterMock).not.toHaveBeenCalled();
    // Count is reset to 0 before adding this batch's size.
    expect(docSetMock).toHaveBeenCalledWith(
      expect.objectContaining({status: "running", count: 1, lastPatchedId: "feed1"}),
      {merge: true}
    );
  });

  it("runs the built-in ancestor-ids back-fill unchanged: bulk single-batch commit, only undefined keys patched", async () => {
    const doc1 = makeDoc("feed1");
    colGetMock.mockResolvedValue({empty: false, docs: [doc1]});

    await indexUtils.patchGroupDocs({collectionPath, patchType: "back-fill", backFillPatchName: "ancestor-ids"});

    expect(admin.firestore().batch).toHaveBeenCalledTimes(1);
    expect(batchUpdateMock).toHaveBeenCalledWith(doc1.ref, {"@entity": "feed", "@user": "user1"});
    expect(batchCommitMock).toHaveBeenCalledTimes(1);
    expect(docSetMock).toHaveBeenCalledWith(
      expect.objectContaining({status: "running", count: 1, lastPatchedId: "feed1"}),
      {merge: true}
    );
    expect(queueGroupPatchSpy).toHaveBeenCalledWith({
      path: collectionPath,
      patchType: "back-fill",
      backFillPatchName: "ancestor-ids",
      appVersion: undefined,
      lastPatchedId: "feed1",
      iteration: 1,
    });
  });

  it("does not patch keys that are already defined on the document", async () => {
    const doc1 = makeDoc("feed1", {"@entity": "feed", "@user": "user1"});
    colGetMock.mockResolvedValue({empty: false, docs: [doc1]});

    await indexUtils.patchGroupDocs({collectionPath, patchType: "back-fill", backFillPatchName: "ancestor-ids"});

    expect(batchUpdateMock).not.toHaveBeenCalled();
    expect(batchCommitMock).not.toHaveBeenCalled();
  });

  it("dispatches to a custom back-fill config registered via initializeEmberFlow options", async () => {
    const customPatchFn = jest.fn().mockResolvedValue(undefined);
    initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: [],
      patchLogicConfigs: [],
      backFillPatchConfigs: [{name: "custom-back-fill", patchFn: customPatchFn}],
    });

    const doc1 = makeDoc("feed1");
    colGetMock.mockResolvedValue({empty: false, docs: [doc1]});

    await indexUtils.patchGroupDocs({collectionPath, patchType: "back-fill", backFillPatchName: "custom-back-fill"});

    expect(customPatchFn).toHaveBeenCalledWith(collectionPath, [doc1]);
    expect(queueGroupPatchSpy).toHaveBeenCalledWith(expect.objectContaining({backFillPatchName: "custom-back-fill"}));
  });

  it("dispatches to runPatchLogics per doc when patchType is patch-logics", async () => {
    const doc1 = makeDoc("feed1");
    const doc2 = makeDoc("feed2");
    colGetMock.mockResolvedValue({empty: false, docs: [doc1, doc2]});

    await indexUtils.patchGroupDocs({collectionPath, patchType: "patch-logics", appVersion: "1.2.3"});

    expect(runPatchLogicsSpy).toHaveBeenCalledTimes(2);
    expect(runPatchLogicsSpy).toHaveBeenNthCalledWith(1, "1.2.3", `/${doc1.ref.path}`);
    expect(runPatchLogicsSpy).toHaveBeenNthCalledWith(2, "1.2.3", `/${doc2.ref.path}`);
    expect(queueGroupPatchSpy).toHaveBeenCalledWith(expect.objectContaining({
      patchType: "patch-logics",
      appVersion: "1.2.3",
      lastPatchedId: "feed2",
    }));
  });

  it("marks the run as error (no silent default) when appVersion is missing for patch-logics", async () => {
    jest.spyOn(console, "error").mockImplementation();
    const doc1 = makeDoc("feed1");
    colGetMock.mockResolvedValue({empty: false, docs: [doc1]});

    await expect(indexUtils.patchGroupDocs({collectionPath, patchType: "patch-logics"})).rejects.toThrow();

    expect(docSetMock).toHaveBeenCalledWith(expect.objectContaining({status: "error"}), {merge: true});
    expect(runPatchLogicsSpy).not.toHaveBeenCalled();
    expect(queueGroupPatchSpy).not.toHaveBeenCalled();
  });

  it("marks the run as error (no silent default) when the back-fill name is unresolved", async () => {
    jest.spyOn(console, "error").mockImplementation();
    const doc1 = makeDoc("feed1");
    colGetMock.mockResolvedValue({empty: false, docs: [doc1]});

    await expect(indexUtils.patchGroupDocs({
      collectionPath,
      patchType: "back-fill",
      backFillPatchName: "does-not-exist",
    })).rejects.toThrow();

    expect(docSetMock).toHaveBeenCalledWith(
      expect.objectContaining({status: "error", error: expect.stringContaining("does-not-exist")}),
      {merge: true}
    );
    expect(queueGroupPatchSpy).not.toHaveBeenCalled();
  });

  it("marks the run as error (no silent default) for an unknown patchType", async () => {
    jest.spyOn(console, "error").mockImplementation();
    const doc1 = makeDoc("feed1");
    colGetMock.mockResolvedValue({empty: false, docs: [doc1]});

    await expect(indexUtils.patchGroupDocs({
      collectionPath,
      patchType: "unknown-type" as any,
    })).rejects.toThrow();

    expect(docSetMock).toHaveBeenCalledWith(expect.objectContaining({status: "error"}), {merge: true});
    expect(queueGroupPatchSpy).not.toHaveBeenCalled();
  });

  it("hard-stops (marks error, no reschedule) when the cursor does not advance", async () => {
    jest.spyOn(console, "error").mockImplementation();
    // The status doc allows the run to proceed with the incoming cursor.
    docGetMock.mockResolvedValue({exists: true, data: () => ({status: "running", lastPatchedId: "feed5"})});
    // The page ends on the very id we started after: a guaranteed runaway loop
    // because rescheduling would re-query the exact same page forever.
    colGetMock.mockResolvedValue({empty: false, docs: [makeDoc("feed5")]});

    await indexUtils.patchGroupDocs({
      collectionPath,
      patchType: "back-fill",
      backFillPatchName: "ancestor-ids",
      lastPatchedId: "feed5",
    });

    expect(docSetMock).toHaveBeenCalledWith(
      expect.objectContaining({status: "error", error: expect.stringContaining("Cursor did not advance")}),
      {merge: true}
    );
    // Crucially, the loop is broken: no reschedule and no patch was applied.
    expect(queueGroupPatchSpy).not.toHaveBeenCalled();
    expect(batchCommitMock).not.toHaveBeenCalled();
  });

  it("circuit breaker aborts a single over-limit invocation without querying or rescheduling", async () => {
    jest.spyOn(console, "error").mockImplementation();
    jest.spyOn(indexUtils._mockable, "getMaxGroupPatchIterations").mockReturnValue(3);

    await indexUtils.patchGroupDocs({
      collectionPath,
      patchType: "back-fill",
      backFillPatchName: "ancestor-ids",
      iteration: 3,
    });

    expect(docSetMock).toHaveBeenCalledWith(
      expect.objectContaining({status: "error", error: expect.stringContaining("Circuit breaker")}),
      {merge: true}
    );
    // Bailed out before touching the collection or rescheduling.
    expect(admin.firestore().collection).not.toHaveBeenCalled();
    expect(queueGroupPatchSpy).not.toHaveBeenCalled();
  });

  it("circuit breaker stops a runaway self-rescheduling loop that never completes", async () => {
    jest.spyOn(console, "error").mockImplementation();
    jest.spyOn(indexUtils._mockable, "getMaxGroupPatchIterations").mockReturnValue(5);
    // Never "completed", so the chain is always allowed to proceed.
    docGetMock.mockResolvedValue({exists: true, data: () => ({status: "running"})});
    // Each page returns a fresh, always-advancing id and is never empty, so the
    // patch would otherwise reschedule itself forever (a runaway backfill).
    let n = 0;
    colGetMock.mockImplementation(async () => ({empty: false, docs: [makeDoc(`feed${n++}`)]}));
    // Simulate Pub/Sub redelivery: each reschedule re-invokes patchGroupDocs with
    // the same params (including the incremented iteration counter).
    queueGroupPatchSpy.mockImplementation(async (p: any) => {
      await indexUtils.patchGroupDocs({
        collectionPath: p.path,
        patchType: p.patchType,
        backFillPatchName: p.backFillPatchName,
        appVersion: p.appVersion,
        lastPatchedId: p.lastPatchedId,
        iteration: p.iteration,
      });
    });

    await indexUtils.patchGroupDocs({collectionPath, patchType: "back-fill", backFillPatchName: "ancestor-ids"});

    // Without the circuit breaker this recursion would never terminate. It stops
    // once the iteration cap is reached and the run is marked as an error.
    expect(docSetMock).toHaveBeenCalledWith(
      expect.objectContaining({status: "error", error: expect.stringContaining("Circuit breaker")}),
      {merge: true}
    );
    // It rescheduled exactly maxIterations times (iterations 0..4) before aborting at 5.
    expect(queueGroupPatchSpy).toHaveBeenCalledTimes(5);
  });
});

describe("ancestorIdsPatchConfig", () => {
  it("is auto-registered as a built-in BackFillPatchConfig named \"ancestor-ids\"", () => {
    initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: [],
      patchLogicConfigs: [],
    });

    const registered = indexUtils._mockable.getOneTimePatchConfigs()
      .find((config) => config.name === "ancestor-ids");
    expect(registered).toBe(indexUtils.ancestorIdsPatchConfig);
  });

  it("throws when a custom BackFillPatchConfig reuses the built-in \"ancestor-ids\" name", () => {
    expect(() => initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: [],
      patchLogicConfigs: [],
      backFillPatchConfigs: [{name: "ancestor-ids", patchFn: jest.fn()}],
    })).toThrow();
  });

  it("throws when two custom BackFillPatchConfigs share the same name", () => {
    expect(() => initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: [],
      patchLogicConfigs: [],
      backFillPatchConfigs: [
        {name: "dup", patchFn: jest.fn()},
        {name: "dup", patchFn: jest.fn()},
      ],
    })).toThrow();
  });
});

describe("onGroupPatchRequest", () => {
  let queueGroupPatchSpy: jest.SpyInstance;
  let updateMock: jest.Mock;

  function makeEvent(data?: Record<string, any>) {
    updateMock = jest.fn().mockResolvedValue(undefined);
    return {
      data: data === undefined ? undefined : {data: () => data, ref: {update: updateMock}},
      params: {requestId: "req1"},
    } as any;
  }

  beforeEach(() => {
    queueGroupPatchSpy = jest.spyOn(distribution, "queueGroupPatch").mockResolvedValue();
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  it("queues a back-fill group patch from the request document", async () => {
    await indexUtils.onGroupPatchRequest(makeEvent({
      path: "/users/user123/feeds",
      patchType: "back-fill",
      backFillPatchName: "ancestor-ids",
    }));

    expect(updateMock).toHaveBeenCalledWith({status: "received", receivedAt: expect.anything()});
    expect(queueGroupPatchSpy).toHaveBeenCalledWith({
      path: "/users/user123/feeds",
      patchType: "back-fill",
      backFillPatchName: "ancestor-ids",
      appVersion: undefined,
    });
  });

  it("queues a patch-logics group patch with appVersion", async () => {
    await indexUtils.onGroupPatchRequest(makeEvent({
      path: "/users/user123/feeds",
      patchType: "patch-logics",
      appVersion: "1.2.0",
    }));

    expect(updateMock).toHaveBeenCalledWith({status: "received", receivedAt: expect.anything()});
    expect(queueGroupPatchSpy).toHaveBeenCalledWith({
      path: "/users/user123/feeds",
      patchType: "patch-logics",
      backFillPatchName: undefined,
      appVersion: "1.2.0",
    });
  });

  it("resets matching status docs to \"reset\" when resetStatus is set, then queues without force", async () => {
    const statusRef1 = {id: "s1"} as unknown as DocumentReference;
    const statusRef2 = {id: "s2"} as unknown as DocumentReference;
    const getMock = jest.fn().mockResolvedValue({
      empty: false,
      size: 2,
      docs: [{ref: statusRef1}, {ref: statusRef2}],
    });
    const where2Mock = jest.fn().mockReturnValue({get: getMock});
    const where1Mock = jest.fn().mockReturnValue({where: where2Mock});
    jest.spyOn(admin.firestore(), "collection").mockReturnValue({
      where: where1Mock,
    } as unknown as CollectionReference);
    const batchSetMock = jest.fn();
    const batchCommitMock = jest.fn().mockResolvedValue({});
    jest.spyOn(admin.firestore(), "batch").mockReturnValue({
      set: batchSetMock,
      commit: batchCommitMock,
    } as unknown as firestore.WriteBatch);

    await indexUtils.onGroupPatchRequest(makeEvent({
      path: "/users/user123/feeds",
      patchType: "back-fill",
      backFillPatchName: "ancestor-ids",
      resetStatus: true,
    }));

    // Located the matching status docs by field query (no doc-id parsing).
    expect(admin.firestore().collection).toHaveBeenCalledWith("@emberflow/internal/group-patches");
    expect(where1Mock).toHaveBeenCalledWith("patchType", "==", "back-fill");
    expect(where2Mock).toHaveBeenCalledWith("backFillPatchName", "==", "ancestor-ids");
    // Stamped each matching doc to "reset", clearing error/count/cursor.
    expect(batchSetMock).toHaveBeenCalledTimes(2);
    expect(batchSetMock).toHaveBeenCalledWith(statusRef1, expect.objectContaining({
      status: "reset",
      error: null,
      count: 0,
      lastPatchedId: null,
    }), {merge: true});
    expect(batchCommitMock).toHaveBeenCalledTimes(1);
    // Then queued the normal (no-force) flow.
    expect(queueGroupPatchSpy).toHaveBeenCalledWith({
      path: "/users/user123/feeds",
      patchType: "back-fill",
      backFillPatchName: "ancestor-ids",
      appVersion: undefined,
    });
  });

  it("resets matching status docs when resetStatus is the string \"true\"", async () => {
    const statusRef1 = {id: "s1"} as unknown as DocumentReference;
    const getMock = jest.fn().mockResolvedValue({
      empty: false,
      size: 1,
      docs: [{ref: statusRef1}],
    });
    const where2Mock = jest.fn().mockReturnValue({get: getMock});
    const where1Mock = jest.fn().mockReturnValue({where: where2Mock});
    jest.spyOn(admin.firestore(), "collection").mockReturnValue({
      where: where1Mock,
    } as unknown as CollectionReference);
    const batchSetMock = jest.fn();
    const batchCommitMock = jest.fn().mockResolvedValue({});
    jest.spyOn(admin.firestore(), "batch").mockReturnValue({
      set: batchSetMock,
      commit: batchCommitMock,
    } as unknown as firestore.WriteBatch);

    await indexUtils.onGroupPatchRequest(makeEvent({
      path: "/users/user123/feeds",
      patchType: "back-fill",
      backFillPatchName: "ancestor-ids",
      resetStatus: "true",
    }));

    // A string "true" (e.g. from a console/HTTP form) is treated the same as a
    // real boolean true, so the matching status docs are still reset.
    expect(admin.firestore().collection).toHaveBeenCalledWith("@emberflow/internal/group-patches");
    expect(batchSetMock).toHaveBeenCalledWith(statusRef1, expect.objectContaining({
      status: "reset",
      error: null,
      count: 0,
      lastPatchedId: null,
    }), {merge: true});
    expect(batchCommitMock).toHaveBeenCalledTimes(1);
    expect(queueGroupPatchSpy).toHaveBeenCalledWith({
      path: "/users/user123/feeds",
      patchType: "back-fill",
      backFillPatchName: "ancestor-ids",
      appVersion: undefined,
    });
  });

  it("does not reset any status docs when resetStatus is not set", async () => {
    const collectionSpy = jest.spyOn(admin.firestore(), "collection");

    await indexUtils.onGroupPatchRequest(makeEvent({
      path: "/users/user123/feeds",
      patchType: "back-fill",
      backFillPatchName: "ancestor-ids",
    }));

    expect(collectionSpy).not.toHaveBeenCalled();
    expect(queueGroupPatchSpy).toHaveBeenCalled();
  });

  it("does nothing when the event has no data", async () => {
    jest.spyOn(console, "error").mockImplementation();
    await indexUtils.onGroupPatchRequest(makeEvent(undefined));
    expect(queueGroupPatchSpy).not.toHaveBeenCalled();
  });

  it("does nothing when path is missing", async () => {
    jest.spyOn(console, "error").mockImplementation();
    await indexUtils.onGroupPatchRequest(makeEvent({patchType: "back-fill"}));
    expect(queueGroupPatchSpy).not.toHaveBeenCalled();
  });

  it("does nothing when patchType is invalid", async () => {
    jest.spyOn(console, "error").mockImplementation();
    await indexUtils.onGroupPatchRequest(makeEvent({
      path: "/users/user123/feeds",
      patchType: "bogus",
    }));
    expect(queueGroupPatchSpy).not.toHaveBeenCalled();
  });
});

describe("executeLogicWithMetrics", () => {
  it("should record execution time, name, and timestamp on success", async () => {
    const fn = jest.fn().mockResolvedValue({
      name: "CustomName",
      status: "finished",
      documents: [],
    } as LogicResult);

    const result = await indexUtils.executeLogicWithMetrics("DefaultName", fn, "1.0.0");

    expect(result.name).toBe("CustomName");
    expect(result.status).toBe("finished");
    expect(result.version).toBe("1.0.0");
    expect(result.execTime).toBeDefined();
    expect(result.timeFinished).toBeDefined();
  });

  it("should catch errors, record execution time and set status error", async () => {
    const fn = jest.fn().mockRejectedValue(new Error("Boom"));

    const result = await indexUtils.executeLogicWithMetrics("FailingLogic", fn);

    expect(result.name).toBe("FailingLogic");
    expect(result.status).toBe("error");
    expect(result.message).toBe("Boom");
    expect(result.documents).toEqual([]);
    expect(result.execTime).toBeDefined();
    expect(result.timeFinished).toBeDefined();
  });

  it("should rethrow without logging when shouldRethrow returns true", async () => {
    const error = new Error("10 ABORTED: Too much contention on these documents.");
    const fn = jest.fn().mockRejectedValue(error);
    const errorSpy = jest.spyOn(console, "error").mockImplementation(() => undefined);

    await expect(indexUtils.executeLogicWithMetrics("Logic", fn, "1.0.0", () => true))
      .rejects.toBe(error);
    expect(errorSpy).not.toHaveBeenCalled();
    errorSpy.mockRestore();
  });

  it("should set the thrown marker only on results built in the catch path", async () => {
    const errorSpy = jest.spyOn(console, "error").mockImplementation(() => undefined);
    const thrownResult = await indexUtils.executeLogicWithMetrics("FailingLogic", jest.fn().mockRejectedValue(new Error("Boom")));
    expect(thrownResult.thrown).toBe(true);

    const successResult = await indexUtils.executeLogicWithMetrics("OkLogic",
      jest.fn().mockResolvedValue({name: "OkLogic", status: "finished", documents: []} as LogicResult));
    expect(successResult).not.toHaveProperty("thrown");

    const returnedErrorResult = await indexUtils.executeLogicWithMetrics("SoftErrorLogic",
      jest.fn().mockResolvedValue({name: "SoftErrorLogic", status: "error", message: "soft skip", documents: []} as LogicResult));
    expect(returnedErrorResult.status).toBe("error");
    expect(returnedErrorResult).not.toHaveProperty("thrown");

    const selfMarkedResult = await indexUtils.executeLogicWithMetrics("SelfMarkedLogic",
      jest.fn().mockResolvedValue({name: "SelfMarkedLogic", status: "error", message: "soft", documents: [], thrown: true} as LogicResult));
    expect(selfMarkedResult.status).toBe("error");
    expect(selfMarkedResult).not.toHaveProperty("thrown");
    errorSpy.mockRestore();
  });

  it("should strip a thrown marker a logic returns itself on the success path", async () => {
    const result = await indexUtils.executeLogicWithMetrics("SelfMarkedLogic",
      jest.fn().mockResolvedValue({name: "SelfMarkedLogic", status: "error", message: "soft skip", documents: [], thrown: true} as LogicResult));
    expect(result).not.toHaveProperty("thrown");
    expect(indexUtils.getFormErrorLogicResults("thrown-only", [result])).toEqual([]);
    expect(indexUtils.getFormErrorLogicResults("all", [result])).toEqual([result]);
  });

  it("should rethrow a contention error without building a result or thrown marker", async () => {
    const error = new Error("10 ABORTED: Too much contention on these documents.");
    const fn = jest.fn().mockRejectedValue(error);
    let result: LogicResult | undefined;
    let caught: unknown;
    try {
      result = await indexUtils.executeLogicWithMetrics("Logic", fn, "1.0.0", () => true);
    } catch (e) {
      caught = e;
    }
    expect(caught).toBe(error);
    expect(result).toBeUndefined();
  });
});

describe("getFormErrorLogicResults", () => {
  const thrown: LogicResult = {name: "thrownLogic", status: "error", message: "Boom", documents: [], thrown: true};
  const returned: LogicResult = {name: "returnedLogic", status: "error", message: "soft skip", documents: []};
  const ok: LogicResult = {name: "okLogic", status: "finished", documents: []};

  it("returns nothing when the option is unset (default)", () => {
    expect(indexUtils.getFormErrorLogicResults(undefined, [thrown, returned, ok])).toEqual([]);
  });

  it("returns nothing for 'finished' and for unknown values", () => {
    expect(indexUtils.getFormErrorLogicResults("finished", [thrown, returned, ok])).toEqual([]);
    expect(indexUtils.getFormErrorLogicResults("bogus" as never, [thrown, returned, ok])).toEqual([]);
  });

  it("returns only thrown error results for 'thrown-only'", () => {
    expect(indexUtils.getFormErrorLogicResults("thrown-only", [thrown, returned, ok])).toEqual([thrown]);
    expect(indexUtils.getFormErrorLogicResults("thrown-only", [returned, ok])).toEqual([]);
  });

  it("returns every error result for 'all'", () => {
    expect(indexUtils.getFormErrorLogicResults("all", [thrown, returned, ok])).toEqual([thrown, returned]);
    expect(indexUtils.getFormErrorLogicResults("all", [ok])).toEqual([]);
  });
});

describe("buildLogicErrorFormMessage", () => {
  const retryWords = /contention|aborted/i;

  it("starts with the prefix, warns about partial saves and names the logic and its message", () => {
    const message = indexUtils.buildLogicErrorFormMessage([
      {name: "renameIngredient", status: "error", message: "No menuItems map", documents: [], thrown: true},
    ]);
    expect(message.startsWith("logic-error:")).toBe(true);
    expect(message).toContain("may already be saved");
    expect(message).toContain("renameIngredient: No menuItems map");
  });

  it("never contains the client retry words 'contention' or 'aborted'", () => {
    const message = indexUtils.buildLogicErrorFormMessage([
      {name: "logicA", status: "error", message: "10 ABORTED: Too much contention on these documents.", documents: [], thrown: true},
      {name: "logicB", status: "error", message: "Aborted due to cross-transaction contention.", documents: [], thrown: true},
      {name: "abortedContentionLogic", status: "error", message: "aborted\ncontention CONTENTION Aborted", documents: [], thrown: true},
    ]);
    expect(message.startsWith("logic-error:")).toBe(true);
    expect(message).not.toMatch(retryWords);
    expect(message).not.toContain("10 aborted");
    expect(message).not.toContain("aborted due to");
    expect(message).toContain("logicA:");
    expect(message).toContain("logicB:");
    expect(message).not.toMatch(/[\r\n]/);
  });

  it("never contains the retry words even when they straddle the truncation limit", () => {
    for (let pad = 180; pad < 205; pad++) {
      const longMessage = "x".repeat(pad) + "contention aborted ".repeat(20);
      const message = indexUtils.buildLogicErrorFormMessage([
        {name: "logicA", status: "error", message: longMessage, documents: [], thrown: true},
      ]);
      expect(message).not.toMatch(retryWords);
    }
  });

  it("lists every failing logic and truncates each message at the limit", () => {
    const long = "y".repeat(indexUtils.LOGIC_ERROR_MAX_MESSAGE_LENGTH + 500);
    const message = indexUtils.buildLogicErrorFormMessage([
      {name: "logic1", status: "error", message: long, documents: [], thrown: true},
      {name: "logic2", status: "error", message: "short", documents: [], thrown: true},
      {name: "logic3", status: "error", documents: [], thrown: true},
    ]);
    expect(message).toContain("logic1: ");
    expect(message).toContain("logic2: short");
    expect(message).toContain("logic3: (no message)");
    const logic1Text = message.split("logic1: ")[1].split("; ")[0];
    expect(logic1Text.length).toBe(indexUtils.LOGIC_ERROR_MAX_MESSAGE_LENGTH);
    expect(logic1Text.endsWith("...")).toBe(true);
  });

  it("bounds the total length when many logics fail", () => {
    const results: LogicResult[] = Array.from({length: 50}, (_, i) => ({
      name: `logic${i}-${"n".repeat(500)}`,
      status: "error" as const,
      message: "m".repeat(1000),
      documents: [],
      thrown: true,
    }));
    const message = indexUtils.buildLogicErrorFormMessage(results);
    expect(message).toContain("(+40 more)");
    expect(message.length).toBeLessThan(4000);
  });
});

describe("resolveLogicErrorFormStatus", () => {
  it("returns the three valid values unchanged and 'finished' when unset, without warning", () => {
    const warnSpy = jest.spyOn(console, "warn").mockImplementation(() => undefined);
    expect(indexUtils.resolveLogicErrorFormStatus(undefined)).toBe("finished");
    expect(indexUtils.resolveLogicErrorFormStatus("finished")).toBe("finished");
    expect(indexUtils.resolveLogicErrorFormStatus("thrown-only")).toBe("thrown-only");
    expect(indexUtils.resolveLogicErrorFormStatus("all")).toBe("all");
    expect(warnSpy).not.toHaveBeenCalled();
    warnSpy.mockRestore();
  });

  it("falls back to 'finished' for an unknown value and warns once per value", () => {
    const warnSpy = jest.spyOn(console, "warn").mockImplementation(() => undefined);
    expect(indexUtils.resolveLogicErrorFormStatus("thrown_only-unit")).toBe("finished");
    expect(indexUtils.resolveLogicErrorFormStatus("thrown_only-unit")).toBe("finished");
    expect(warnSpy).toHaveBeenCalledTimes(1);
    expect(warnSpy.mock.calls[0][0]).toContain("Unknown projectConfig.logicErrorFormStatus value \"thrown_only-unit\"");
    expect(warnSpy.mock.calls[0][0]).toContain("Falling back to \"finished\"");
    warnSpy.mockRestore();
  });
});

describe("rewriteRetryWords", () => {
  it("rewrites contention and aborted case-insensitively and leaves other text alone", () => {
    expect(indexUtils.rewriteRetryWords("10 ABORTED: Too much contention. Aborted due to CONTENTION"))
      .toBe("10 stopped: Too much conflict. stopped due to conflict");
    expect(indexUtils.rewriteRetryWords("line1\nline2")).toBe("line1\nline2");
  });
});

describe("toReadableErrorMessage", () => {
  it("returns the message of an Error", () => {
    expect(indexUtils.toReadableErrorMessage(new Error("Boom"))).toBe("Boom");
  });

  it("returns strings as-is and never [object Object] for objects", () => {
    expect(indexUtils.toReadableErrorMessage("plain")).toBe("plain");
    expect(indexUtils.toReadableErrorMessage({message: "from object"})).toBe("from object");
    expect(indexUtils.toReadableErrorMessage({code: 7})).toBe("{\"code\":7}");
    expect(indexUtils.toReadableErrorMessage({})).toBe("Unknown error");
    expect(indexUtils.toReadableErrorMessage(undefined)).toBe("Unknown error");
    expect(indexUtils.toReadableErrorMessage(42)).toBe("42");
    const circular: Record<string, unknown> = {};
    circular.self = circular;
    expect(indexUtils.toReadableErrorMessage(circular)).toBe("Unknown error");
  });
});

describe("transactional read contention", () => {
  const contentionError = Object.assign(
    new Error("10 ABORTED: Aborted due to cross-transaction contention."),
    {code: 10},
  );
  const action = {
    eventContext: {
      id: "1", uid: "u", docId: "d", formId: "f", docPath: "users/u", entity: "user",
    },
    actionType: "create",
    document: {},
    status: "processing",
    timeCreated: firestore.Timestamp.now(),
    modifiedFields: {field1: "value"},
    user: {},
    metadata: {},
    appVersion: "1.0.0",
  } as unknown as Action;

  let errorSpy: jest.SpyInstance;

  const init = (logicFns: LogicConfig["logicFn"][]) => {
    initializeEmberFlow({
      projectConfig,
      admin,
      dbStructure,
      Entity,
      securityConfigs,
      validatorConfigs,
      logicConfigs: logicFns.map((logicFn, i) => ({
        name: `logic${i}`,
        actionTypes: ["create"],
        modifiedFields: "all",
        entities: "all",
        logicFn,
        version: "1",
      })),
      patchLogicConfigs: [],
    });
  };

  beforeEach(() => {
    errorSpy = jest.spyOn(console, "error").mockImplementation(() => undefined);
  });

  afterEach(() => {
    errorSpy.mockRestore();
  });

  it("detects contention errors", () => {
    expect(indexUtils.isTransactionContentionError(contentionError)).toBe(true);
    expect(indexUtils.isTransactionContentionError(new Error("10 ABORTED: Too much contention"))).toBe(true);
    expect(indexUtils.isTransactionContentionError(new Error("boom"))).toBe(false);
    expect(indexUtils.isTransactionContentionError(undefined)).toBe(false);
  });

  it("rethrows an aborted txnGet read without logging and skips remaining logics", async () => {
    const txnGet = {get: jest.fn().mockRejectedValue(contentionError)} as unknown as TxnGet;
    const logic1 = jest.fn(async (txn: TxnGet) => {
      await txn.get({} as any);
      return {name: "logic0", status: "finished" as const, documents: []};
    });
    const logic2 = jest.fn();
    init([logic1, logic2]);

    await expect(indexUtils.runBusinessLogics(txnGet, action, "1")).rejects.toBe(contentionError);
    expect(logic2).not.toHaveBeenCalled();
    expect(errorSpy).not.toHaveBeenCalled();
  });

  it("rethrows even when the logic swallowed the aborted txnGet read", async () => {
    const txnGet = {get: jest.fn().mockRejectedValue(contentionError)} as unknown as TxnGet;
    const logic1 = jest.fn(async (txn: TxnGet) => {
      await txn.get({} as any).catch(() => undefined);
      return {name: "logic0", status: "finished" as const, documents: []};
    });
    const logic2 = jest.fn();
    init([logic1, logic2]);

    await expect(indexUtils.runBusinessLogics(txnGet, action, "1")).rejects.toBe(contentionError);
    expect(logic2).not.toHaveBeenCalled();
  });

  it("still records contention errors from non-transactional reads as logic errors", async () => {
    const txnGet = {get: jest.fn()} as unknown as TxnGet;
    const logic1 = jest.fn().mockRejectedValue(contentionError);
    const logic2 = jest.fn().mockResolvedValue({name: "logic1", status: "finished", documents: []});
    init([logic1, logic2]);

    const {logicResults} = await indexUtils.runBusinessLogics(txnGet, action, "1");

    expect(logicResults.map((r) => r.status)).toEqual(["error", "finished"]);
    expect(errorSpy).toHaveBeenCalledTimes(1);
    expect(logicResults[0].thrown).toBe(true);
    expect(logicResults[1]).not.toHaveProperty("thrown");
  });

  it("passes successful txnGet reads through unchanged", async () => {
    const snapshot = {data: () => ({a: 1})};
    const txnGet = {get: jest.fn().mockResolvedValue(snapshot)} as unknown as TxnGet;
    const logic1 = jest.fn(async (txn: TxnGet) => {
      const snap = await txn.get({} as any) as any;
      return {name: "logic0", status: "finished" as const, documents: [], message: String(snap.data().a)};
    });
    init([logic1]);

    const {logicResults} = await indexUtils.runBusinessLogics(txnGet, action, "1");

    expect(logicResults[0].message).toBe("1");
    expect(txnGet.get).toHaveBeenCalledTimes(1);
  });
});

describe("resolveViewAndPatchLogicTriggers", () => {
  beforeEach(() => {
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
  });

  it("should identify view logics and patch logics matching the documents", () => {
    const doc1: LogicResultDoc = {
      action: "merge",
      dstPath: "users/user1",
      doc: {name: "Alice"},
    };

    const triggers = indexUtils.resolveViewAndPatchLogicTriggers([doc1], "2.0.0");
    expect(triggers.docsForViewLogics).toBeDefined();
    expect(triggers.pathsForPatchLogics).toBeDefined();
    expect(triggers.pathsForPatchLogics.has("users/user1")).toBe(true);
  });
});

describe("distributeAndCascadeLogicResultDocs", () => {
  let distributeDocSpy: jest.SpyInstance;
  let expandConsolidateSpy: jest.SpyInstance;
  let distributeFnNonTransactionalSpy: jest.SpyInstance;
  let queueRunViewLogicsSpy: jest.SpyInstance;
  let queueRunPatchLogicsSpy: jest.SpyInstance;

  beforeEach(() => {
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

    distributeDocSpy = jest.spyOn(indexUtils._mockable, "distributeDoc").mockResolvedValue({} as any);
    expandConsolidateSpy = jest.spyOn(indexUtils._mockable, "expandConsolidateAndGroupByDstPath").mockResolvedValue(new Map());
    distributeFnNonTransactionalSpy = jest.spyOn(indexUtils._mockable, "distributeFnNonTransactional").mockResolvedValue([]);
    queueRunViewLogicsSpy = jest.spyOn(indexUtils._mockable, "queueRunViewLogics").mockResolvedValue();
    queueRunPatchLogicsSpy = jest.spyOn(indexUtils._mockable, "queueRunPatchLogics").mockResolvedValue();
  });

  afterEach(() => {
    distributeDocSpy.mockRestore();
    expandConsolidateSpy.mockRestore();
    distributeFnNonTransactionalSpy.mockRestore();
    queueRunViewLogicsSpy.mockRestore();
    queueRunPatchLogicsSpy.mockRestore();
  });

  it("should return empty arrays when docs is empty", async () => {
    const result = await indexUtils.distributeAndCascadeLogicResultDocs([], "1.0.0", "1.0.0");
    expect(result.distributedDocs).toEqual([]);
    expect(result.docsForViewLogics).toEqual([]);
    expect(result.pathsForPatchLogics.size).toBe(0);
  });

  it("should distribute submit-form directly and consolidate other docs", async () => {
    const submitFormDoc: LogicResultDoc = {
      action: "submit-form",
      dstPath: "forms/form1",
      doc: {formData: "{}"},
    };
    const userDoc: LogicResultDoc = {
      action: "merge",
      dstPath: "users/user1",
      doc: {name: "Test"},
    };

    distributeFnNonTransactionalSpy.mockResolvedValue([userDoc]);

    const result = await indexUtils.distributeAndCascadeLogicResultDocs(
      [submitFormDoc, userDoc],
      "2.0.0",
      "2.0.0",
    );

    expect(distributeDocSpy).toHaveBeenCalledWith(submitFormDoc, "2.0.0");
    expect(expandConsolidateSpy).toHaveBeenCalledWith([userDoc]);
    expect(distributeFnNonTransactionalSpy).toHaveBeenCalled();
    expect(result.distributedDocs).toEqual([userDoc]);
    expect(queueRunPatchLogicsSpy).toHaveBeenCalledWith("2.0.0", "users/user1");
  });
});
