import {db} from "../../index";
import * as admin from "firebase-admin";
import {BatchUtil, removeFieldsIfDocExists} from "../../utils/batch";

// Mock Firestore and necessary functions
const setMock = jest.fn();
const updateMock = jest.fn();
const commitMock = jest.fn();
const deleteMock = jest.fn();
jest.mock("../../index", () => ({
  db: {
    batch: jest.fn().mockImplementation(() =>{
      return {
        set: setMock,
        update: updateMock,
        commit: commitMock.mockResolvedValue(undefined),
        delete: deleteMock,
      };
    }),
    collection: jest.fn().mockReturnThis(),
    doc: jest.fn().mockReturnThis(),
  },
}));

describe("Batch", () => {
  const batch = BatchUtil.create();
  const collectionRef = db.collection("example-collection");
  const documentRef = collectionRef.doc("example-document");
  const documentData = {name: "John Doe", age: 30};

  beforeEach(() => {
    jest.clearAllMocks();
  });

  describe("create", () => {
    it("should return a fresh instance on every call (factory, not singleton)", () => {
      expect(BatchUtil.create()).not.toBe(BatchUtil.create());
    });

    it("should default BATCH_SIZE to 100", () => {
      expect(BatchUtil.create().BATCH_SIZE).toBe(100);
    });

    it("should honor a custom batch size", () => {
      expect(BatchUtil.create(5).BATCH_SIZE).toBe(5);
    });
  });

  describe("commit", () => {
    it("should commit the current batch", async () => {
      await batch.set(documentRef, documentData);
      await batch.commit();

      expect(db.batch().commit).toHaveBeenCalled();
      expect(batch.pendingWrites).toBe(0);
    });

    it("should be a no-op when there is nothing to flush", async () => {
      const emptyBatch = BatchUtil.create();
      await emptyBatch.commit();

      expect(commitMock).not.toHaveBeenCalled();
      expect(emptyBatch.pendingWrites).toBe(0);
    });

    it("should stay usable after an underlying commit failure", async () => {
      const resilientBatch = BatchUtil.create();
      commitMock.mockRejectedValueOnce(new Error("commit failed"));

      await resilientBatch.set(documentRef, documentData);
      await expect(resilientBatch.commit()).rejects.toThrow("commit failed");

      // The instance must not be bricked by a single failed commit.
      await resilientBatch.set(documentRef, documentData);
      await expect(resilientBatch.commit()).resolves.toBeUndefined();
      expect(resilientBatch.pendingWrites).toBe(0);
    });
  });

  describe("flush", () => {
    it("should commit any pending writes", async () => {
      const flushableBatch = BatchUtil.create();
      await flushableBatch.set(documentRef, documentData);
      await flushableBatch.flush();

      expect(commitMock).toHaveBeenCalledTimes(1);
      expect(flushableBatch.pendingWrites).toBe(0);
    });
  });

  describe("set", () => {
    it("should add a set operation to the batch", async () => {
      try {
        expect(batch.pendingWrites).toBe(0);
        await batch.set(documentRef, documentData);

        expect(db.batch().set).toHaveBeenCalledWith(documentRef, documentData);
        expect(batch.pendingWrites).toBe(1);
      } finally {
        await batch.commit();
      }
    });

    it("should commit the batch if write count reaches the batch size", async () => {
      try {
        const writeCount = batch.BATCH_SIZE - 1; // Reach one less than the batch size

        for (let i = 0; i < writeCount; i++) {
          await batch.set(documentRef, documentData);
        }

        expect(db.batch().set).toHaveBeenCalledTimes(writeCount);
        expect(db.batch().commit).not.toHaveBeenCalled();
        expect(batch.pendingWrites).toBe(writeCount);

        await batch.set(documentRef, documentData);

        expect(db.batch().set).toHaveBeenCalledTimes(writeCount + 1);
        expect(db.batch().commit).toHaveBeenCalled();
        expect(batch.pendingWrites).toBe(0);
      } finally {
        await batch.commit();
      }
    });
  });

  describe("delete", () => {
    it("should add a delete operation to the batch", async () => {
      try {
        expect(batch.pendingWrites).toBe(0);
        await batch.deleteDoc(documentRef);

        expect(db.batch().delete).toHaveBeenCalled();
        expect(batch.pendingWrites).toBe(1);
      } finally {
        await batch.commit();
      }
    });

    it("should commit the batch if write count reaches the batch size", async () => {
      try {
        const writeCount = batch.BATCH_SIZE - 1; // Reach one less than the batch size

        for (let i = 0; i < writeCount; i++) {
          await batch.deleteDoc(documentRef);
        }

        expect(db.batch().delete).toHaveBeenCalledTimes(writeCount);
        expect(db.batch().commit).not.toHaveBeenCalled();
        expect(batch.pendingWrites).toBe(writeCount);

        await batch.deleteDoc(documentRef);

        expect(db.batch().delete).toHaveBeenCalledTimes(writeCount + 1);
        expect(db.batch().commit).toHaveBeenCalled();
        expect(batch.pendingWrites).toBe(0);
      } finally {
        await batch.commit();
      }
    });
  });

  describe("concurrency", () => {
    it("should serialize concurrent writes without corrupting the batch", async () => {
      const concurrentBatch = BatchUtil.create(3);

      await Promise.all([
        concurrentBatch.set(documentRef, documentData),
        concurrentBatch.set(documentRef, documentData),
        concurrentBatch.set(documentRef, documentData),
        concurrentBatch.set(documentRef, documentData),
        concurrentBatch.set(documentRef, documentData),
      ]);

      // All five writes are applied, and the auto-commit fires exactly once
      // (at the third write); the remaining two stay buffered.
      expect(setMock).toHaveBeenCalledTimes(5);
      expect(commitMock).toHaveBeenCalledTimes(1);
      expect(concurrentBatch.pendingWrites).toBe(2);

      await concurrentBatch.commit();
      expect(commitMock).toHaveBeenCalledTimes(2);
      expect(concurrentBatch.pendingWrites).toBe(0);
    });
  });
});

describe("removing fields", () => {
  const {FieldPath, FieldValue} = admin.firestore;
  const docRef = (path: string, update = jest.fn().mockResolvedValue({})) =>
    ({path, update} as unknown as admin.firestore.DocumentReference);
  const notFound = Object.assign(new Error("No document to update"), {code: 5});
  const denied = Object.assign(new Error("Denied"), {code: 7});

  beforeEach(() => {
    jest.clearAllMocks();
    jest.spyOn(console, "info").mockImplementation();
  });

  it("ignores a missing document and passes on any other error", async () => {
    await expect(removeFieldsIfDocExists(
      docRef("a/1", jest.fn().mockRejectedValue(notFound)), [new FieldPath("x")])).resolves.toBeUndefined();
    await expect(removeFieldsIfDocExists(
      docRef("a/1", jest.fn().mockRejectedValue(denied)), [new FieldPath("x")])).rejects.toBe(denied);
  });

  it("does nothing without fields", async () => {
    const ref = docRef("a/1");
    await removeFieldsIfDocExists(ref, []);
    expect(ref.update).not.toHaveBeenCalled();
  });

  it("updates each document once, after the batched writes", async () => {
    const batch = BatchUtil.create();
    const order: string[] = [];
    commitMock.mockImplementationOnce(async () => {
      order.push("batch");
    });
    const first = docRef("a/1", jest.fn(async () => {
      order.push("removal");
    }));
    await batch.set(docRef("a/2"), {name: "x"});
    await batch.removeField(first, new FieldPath("x"));
    await batch.removeField(first, new FieldPath("y", "z"));
    expect(batch.pendingWrites).toBe(2);
    await batch.commit();

    expect(order).toEqual(["batch", "removal"]);
    expect(first.update).toHaveBeenCalledTimes(1);
    expect(first.update).toHaveBeenCalledWith(
      new FieldPath("x"), FieldValue.delete(), new FieldPath("y", "z"), FieldValue.delete());
    expect(batch.pendingWrites).toBe(0);
  });

  it("still removes the other fields when one document fails, then reports it", async () => {
    const batch = BatchUtil.create();
    const ok = docRef("a/3");
    await batch.removeField(docRef("a/1", jest.fn().mockRejectedValue(denied)), new FieldPath("x"));
    await batch.removeField(docRef("a/2", jest.fn().mockRejectedValue(notFound)), new FieldPath("x"));
    await batch.removeField(ok, new FieldPath("x"));
    await expect(batch.commit()).rejects.toBe(denied);
    expect(ok.update).toHaveBeenCalledTimes(1);
  });
});
