import {debounce} from "../../utils/functions";
import {Instructions} from "../../types";
import {CloudEvent} from "firebase-functions/lib/v2/core";
import type {MessagePublishedData} from "firebase-functions/v2/pubsub";
const isProcessedMock = jest.fn().mockResolvedValue(false);
const trackProcessedIdsMock = jest.fn().mockResolvedValue({});
import {instructionsReducer} from "../../utils/distribution";
jest.useFakeTimers();
jest.mock("../../utils/pubsub", () => {
  return {
    pubsubUtils: {
      isProcessed: isProcessedMock,
      trackProcessedIds: trackProcessedIdsMock,
    },
  };
});

describe("debounce", () => {
  let setTimeoutSpy: jest.SpyInstance;
  let clearTimeoutSpy: jest.SpyInstance;
  let consoleDebugSpy: jest.SpyInstance;
  let func: jest.Mock;

  function createEvent() {
    return {
      id: "test-event",
      data: {
        message: {
          json: {
            action: "merge",
            priority: "high",
            instructions: {"sample": "++"},
            dstPath: "/users/test-user-id/documents/doc1",
          },
        },
      },
    } as CloudEvent<MessagePublishedData>;
  }

  beforeEach(() => {
    clearTimeoutSpy = jest.spyOn(global, "clearTimeout");
    setTimeoutSpy = jest.spyOn(global, "setTimeout");
    consoleDebugSpy = jest.spyOn(console, "debug");
    func = jest.fn();
  });

  afterEach(() => {
    jest.clearAllMocks();
    jest.clearAllTimers();
  });

  it("should invoke function without reducer", async () => {
    const func = jest.fn();
    const debouncedFunc = debounce(func, 200);

    debouncedFunc();
    await jest.advanceTimersByTimeAsync(200);

    expect(consoleDebugSpy).toHaveBeenCalledTimes(2);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(1, "debouncing");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(2, "debounce timeout is reached");
    expect(clearTimeoutSpy).toHaveBeenCalledTimes(0);
    expect(setTimeoutSpy).toHaveBeenCalledTimes(1);
    expect(func).toHaveBeenCalledTimes(1);
  });

  it("should invoke function with reducer", async () => {
    const debouncedFunc = debounce(func, 200, 1000, {
      reducerFn: instructionsReducer,
      initialValueFactory: () => {
        return new Map<string, Instructions>();
      },
    },);
    const reducedInstructions: Map<string, Instructions> = new Map();
    const instructions = {"sample": "++"};
    reducedInstructions.set("/users/test-user-id/documents/doc1", instructions);

    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(200);

    expect(consoleDebugSpy).toHaveBeenCalledTimes(6);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(1, "Schedule processing queue using setTimeout");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(2, "debouncing");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(3, "Now processing queue using setTimeout");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(4, "Instructions reducer: Existing instructions", undefined);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(5, "Instructions reducer: Reduced instructions", reducedInstructions);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(6, "debounce timeout is reached");
    expect(clearTimeoutSpy).toHaveBeenCalledTimes(0);
    expect(setTimeoutSpy).toHaveBeenCalledTimes(2);
    expect(func).toHaveBeenCalledTimes(1);
    expect(func).toHaveBeenCalledWith(reducedInstructions);
  });

  it("should invoke function when there are multiple events in queue", async () => {
    const debouncedFunc = debounce(func, 200, 1000, {
      reducerFn: instructionsReducer,
      initialValueFactory: () => {
        return new Map<string, Instructions>();
      },
    },);
    const reducedInstructions: Map<string, Instructions> = new Map();
    const instructions = {"sample": "+3"};
    reducedInstructions.set("/users/test-user-id/documents/doc1", instructions);

    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);
    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);
    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(200);

    expect(consoleDebugSpy).toHaveBeenCalledTimes(16);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(1, "Schedule processing queue using setTimeout");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(2, "debouncing");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(3, "Now processing queue using setTimeout");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(4, "Instructions reducer: Existing instructions", undefined);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(5, "Instructions reducer: Reduced instructions", reducedInstructions);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(6, "Schedule processing queue using setTimeout");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(7, "debouncing");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(8, "Now processing queue using setTimeout");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(9, "Instructions reducer: Existing instructions", instructions);
    // this should be ++, terminal also says it is ++, yet jest says it is +3
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(10, "Instructions reducer: Reduced instructions", reducedInstructions);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(11, "Schedule processing queue using setTimeout");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(12, "debouncing");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(13, "Now processing queue using setTimeout");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(14, "Instructions reducer: Existing instructions", instructions);
    // this should be +2, terminal also says it is +2, yet jest says it is +3
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(15, "Instructions reducer: Reduced instructions", reducedInstructions);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(16, "debounce timeout is reached");
    expect(clearTimeoutSpy).toHaveBeenCalledTimes(2);
    expect(setTimeoutSpy).toHaveBeenCalledTimes(6);
    expect(func).toHaveBeenCalledTimes(1);
    expect(func).toHaveBeenCalledWith(reducedInstructions);
  });

  it("should invoke function when maxWait is reached", async () => {
    const debouncedFunc = debounce(func, 200, 1000, {
      reducerFn: instructionsReducer,
      initialValueFactory: () => {
        return new Map<string, Instructions>();
      },
    },);
    const reducedInstructions: Map<string, Instructions> = new Map();
    const instructions = {"sample": "+11"};
    reducedInstructions.set("/users/test-user-id/documents/doc1", instructions);

    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);
    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);
    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);
    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);
    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);
    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);
    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);
    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);
    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);
    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);
    debouncedFunc(createEvent());
    await jest.advanceTimersByTimeAsync(100);

    expect(consoleDebugSpy).toHaveBeenCalledTimes(56);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(1, "Schedule processing queue using setTimeout");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(2, "debouncing");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(3, "Now processing queue using setTimeout");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(4, "Instructions reducer: Existing instructions", undefined);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(5, "Instructions reducer: Reduced instructions", reducedInstructions);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(6, "Schedule processing queue using setTimeout");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(49, "Instructions reducer: Existing instructions", instructions);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(50, "Instructions reducer: Reduced instructions", reducedInstructions);
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(51, "Schedule processing queue using setTimeout");
    expect(consoleDebugSpy).toHaveBeenNthCalledWith(52, "debounce maxWait is reached");
    expect(clearTimeoutSpy).toHaveBeenCalledTimes(10);
    expect(setTimeoutSpy).toHaveBeenCalledTimes(23);
    expect(func).toHaveBeenCalledTimes(1);
    expect(func).toHaveBeenCalledWith(reducedInstructions);
  });

  it("should return a promise that resolves only after the function completes", async () => {
    let functionCompleted = false;
    const asyncFunc = jest.fn().mockImplementation(async () => {
      await new Promise((resolve) => setTimeout(resolve, 100));
      functionCompleted = true;
    });

    const debouncedFunc = debounce(asyncFunc, 200);

    const promise = debouncedFunc();
    expect(functionCompleted).toBe(false);

    await jest.advanceTimersByTimeAsync(200);
    // The invokeFunction is called, which calls asyncFunc.
    // Since asyncFunc is async, we need to wait for it.
    await jest.advanceTimersByTimeAsync(100);

    await promise;
    expect(functionCompleted).toBe(true);
    expect(asyncFunc).toHaveBeenCalledTimes(1);
  });

  it("should resolve all pending promises when the function completes", async () => {
    const asyncFunc = jest.fn().mockImplementation(async () => {
      await new Promise((resolve) => setTimeout(resolve, 50));
    });

    const debouncedFunc = debounce(asyncFunc, 200);

    const p1 = debouncedFunc();
    const p2 = debouncedFunc();
    const p3 = debouncedFunc();

    let p1Resolved = false;
    let p2Resolved = false;
    let p3Resolved = false;

    p1.then(() => p1Resolved = true);
    p2.then(() => p2Resolved = true);
    p3.then(() => p3Resolved = true);

    await jest.advanceTimersByTimeAsync(200); // Trigger debounce
    await jest.advanceTimersByTimeAsync(50); // Complete async work

    await Promise.all([p1, p2, p3]);
    expect(p1Resolved).toBe(true);
    expect(p2Resolved).toBe(true);
    expect(p3Resolved).toBe(true);
  });

  it("should handle errors in the debounced function and still resolve promises", async () => {
    const errorFunc = jest.fn().mockRejectedValue(new Error("Async Error"));
    const consoleErrorSpy = jest.spyOn(console, "error").mockImplementation();

    const debouncedFunc = debounce(errorFunc, 200);

    const promise = debouncedFunc();

    await jest.advanceTimersByTimeAsync(200);

    // Even if it fails, the promise should resolve (or we might want it to reject,
    // but current implementation resolves it in currentResolves.forEach((resolve) => resolve()))
    // Let's verify current behavior.
    await promise;

    expect(errorFunc).toHaveBeenCalledTimes(1);
    expect(consoleErrorSpy).toHaveBeenCalled();
  });

  it("should not process the same accumulator twice when execution is slower than wait time (concurrency)", async () => {
    const processedAccumulators: any[] = [];

    const processFn = jest.fn(async (acc: any[]) => {
      // Simulate slow processing
      await new Promise((resolve) => setTimeout(resolve, 500));
      processedAccumulators.push(acc);
    });

    const reducer = {
      reducerFn: (acc: any[], val: number) => {
        acc.push(val);
      },
      initialValueFactory: () => [],
    };

    const debouncedFn = debounce<[number], any[]>(processFn, 50, undefined, reducer);

    // Trigger 1
    const p1 = debouncedFn(1);

    // Advance 60ms.
    // T=0 -> T=60.
    // At T=50, debounce timeout 1 fires.
    // Calls invokeFunction.
    // invokeFunction calls processFn.
    // processFn calls setTimeout(500). Schedules for T=550.
    // invokeFunction awaits.
    await jest.advanceTimersByTimeAsync(60);

    // Trigger 2
    const p2 = debouncedFn(2);
    // Schedules timeout for T=110.

    // Advance 100ms.
    // T=60 -> T=160.
    // At T=110, debounce timeout 2 fires.
    // Calls invokeFunction (Instance 2).
    // Instance 1 is pending (waiting for T=550).
    // Instance 2 should see isInvoking=true and return.
    await jest.advanceTimersByTimeAsync(100);

    // Now complete the first processing (T=550).
    // We need to advance to T=550.
    // Current T=160. Need +400.
    await jest.advanceTimersByTimeAsync(400);

    // Now Instance 1 finishes Batch 1.
    // Loop continues.
    // Processes Batch 2 (Acc2).
    // processFn calls setTimeout(500). Schedules for T=1050.

    // Advance to finish Batch 2.
    await jest.advanceTimersByTimeAsync(600);

    await Promise.all([p1, p2]);

    expect(processFn).toHaveBeenCalledTimes(2);
    const uniqueAccumulators = new Set(processedAccumulators);
    expect(uniqueAccumulators.size).toBe(2);
    const allValues = processedAccumulators.flat();
    expect(allValues.filter((v: any) => v === 1).length).toBe(1);
    expect(allValues.filter((v: any) => v === 2).length).toBe(1);
  });

  it("repro: should lose data if new events are added to the currently executing accumulator", async () => {
    const processedBatches: any[] = [];
    const processFn = jest.fn(async (acc: number[]) => {
      const batchToProcess = [...acc];
      await new Promise((resolve) => setTimeout(resolve, 100));
      processedBatches.push(batchToProcess);
    });
    const reducer = {
      reducerFn: (acc: number[], val: number) => {
        acc.push(val);
      },
      initialValueFactory: () => [],
    };
    const debouncedFn = debounce<[number], number[]>(processFn, 50, undefined, reducer);
    debouncedFn(1);
    await jest.advanceTimersByTimeAsync(60);
    debouncedFn(2);
    await jest.advanceTimersByTimeAsync(1000);
    expect(processedBatches.length).toBe(2);
    expect(processedBatches[0]).toEqual([1]);
    expect(processedBatches[1]).toEqual([2]);
  });

  it("repro: should NOT process a second batch immediately if it arrives while the first is processing (Lazy Drain)", async () => {
    const initialTime = Date.now();
    const startTimes: number[] = [];

    const processFn = jest.fn(async (acc: number[]) => {
      startTimes.push(Date.now() - initialTime);
      await new Promise((resolve) => setTimeout(resolve, 50));
    });

    const reducer = {
      reducerFn: (acc: number[], val: number) => {
        acc.push(val);
      },
      initialValueFactory: () => [],
    };

    const debouncedFn = debounce<[number], number[]>(processFn, 100, undefined, reducer);

    // 1. Event A at T=0
    debouncedFn(1);

    // 2. Advance to T=100. Timer A fires. Call 1 starts.
    await jest.advanceTimersByTimeAsync(100);

    // 3. Event B at T=100.
    debouncedFn(2);

    // 4. Advance to T=160.
    // Call 1 finishes at T=150.
    // If Aggressive: Call 2 starts at T=150.
    // If Lazy: Call 2 starts at T=200 (Timer B).
    await jest.advanceTimersByTimeAsync(60);

    // 5. Advance to T=250.
    await jest.advanceTimersByTimeAsync(90);

    expect(startTimes.length).toBe(2);
    // Call 1 started around 100
    expect(Math.abs(startTimes[0] - 100)).toBeLessThan(10);

    // Call 2 should start around 200 (Lazy) NOT 150 (Aggressive)
    expect(startTimes[1]).toBeGreaterThanOrEqual(190);
  });

  describe("when the wall clock disagrees with the timer", () => {
    const reducer = {
      reducerFn: async (acc: number[], val: number) => {
        acc.push(val);
      },
      initialValueFactory: () => [] as number[],
    };

    // setSystemTime moves Date only; pending timers still fire on schedule.
    function moveClock(ms: number) {
      jest.setSystemTime(Date.now() + ms);
    }

    it.each([
      ["1 ms short", -1],
      ["moved back a minute", -60_000],
    ])("should still run a reducer batch when the clock is %s", async (_name, shift) => {
      const debouncedFunc = debounce<[number], number[]>(func, 200, 1000, reducer);
      const resolved = jest.fn();

      debouncedFunc(1).then(resolved);
      await jest.advanceTimersByTimeAsync(100);
      moveClock(shift);
      await jest.advanceTimersByTimeAsync(100);

      expect(func).toHaveBeenCalledTimes(1);
      expect(func).toHaveBeenCalledWith([1]);
      expect(resolved).toHaveBeenCalledTimes(1);
    });

    it("should still run without a reducer when the clock is 1 ms short", async () => {
      const debouncedFunc = debounce<[number], number[]>(func, 200);
      const resolved = jest.fn();

      debouncedFunc(1).then(resolved);
      await jest.advanceTimersByTimeAsync(100);
      moveClock(-1);
      await jest.advanceTimersByTimeAsync(100);

      expect(func).toHaveBeenCalledTimes(1);
      expect(func).toHaveBeenCalledWith(1);
      expect(resolved).toHaveBeenCalledTimes(1);
    });

    it("should release all 80 messages of a full instance when no later message arrives", async () => {
      const debouncedFunc = debounce<[number], number[]>(func, 200, 1000, reducer);
      const resolved = jest.fn();
      const values = Array.from({length: 80}, (_, i) => i);

      values.forEach((i) => debouncedFunc(i).then(resolved));
      await jest.advanceTimersByTimeAsync(100);
      moveClock(-1);
      await jest.advanceTimersByTimeAsync(100);

      expect(func).toHaveBeenCalledTimes(1);
      expect(func).toHaveBeenCalledWith(values);
      expect(resolved).toHaveBeenCalledTimes(80);
    });
  });

  it("should wait the full delay after the last call", async () => {
    const debouncedFunc = debounce<[number], number[]>(func, 200);

    debouncedFunc(1);
    await jest.advanceTimersByTimeAsync(150);
    debouncedFunc(2);
    await jest.advanceTimersByTimeAsync(199);
    expect(func).not.toHaveBeenCalled();

    await jest.advanceTimersByTimeAsync(1);
    expect(func).toHaveBeenCalledTimes(1);
    expect(func).toHaveBeenCalledWith(2);
  });
});
