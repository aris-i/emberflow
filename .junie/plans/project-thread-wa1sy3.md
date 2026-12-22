# Plan: stop `debounce` from stranding a batch until the function times out

Branch: `claude/project-thread-wa1sy3` off `master`.

## Goal

On 22 Dec 2026 (Asia/Manila) one production `onMessageInstructionsQueue` instance held 80
Pub/Sub messages from 5:15 to 5:24 PM, until the 540 s function timeout ended them. The
instructions in that batch were applied about 9 minutes late. Logs show the same 540 s
stall twice on 13 Dec.

`onMessageInstructionsQueue` is the only function wrapped in `debounce`
(`src/utils/functions.ts`). Each message waits on a promise that resolves only when its
batch runs. When the debounce timer fires, it does this:

```ts
timeoutId = undefined;
if (lastTimeCalled) {
  const timeSinceLastCalled = Date.now() - lastTimeCalled;
  if (timeSinceLastCalled < wait) {
    return; // batch skipped, nothing rescheduled
  }
}
```

`setTimeout` runs on Node's monotonic clock and `Date.now()` is the wall clock, rounded to
whole milliseconds. A 200 ms timer can therefore fire when `Date.now()` has moved only
199 ms, or less if the system clock was adjusted. The batch is then skipped with no timer
left. Only another message on the same instance can rescue it. If the instance is already
at its concurrency limit of 80, or traffic simply stops, nothing arrives and every message
waits for the timeout.

Reproduced with the 2.5.0 build, real timers and an untouched clock: of 20,000 separate
single-call debouncers (`wait` 200, `maxWait` 1000), 496 (2.5%) never ran. The rate depends
on machine load; the point is that no clock change or unusual input is needed.

After this change, a debounce timer that fires always runs its batch.

## Out of scope

- `wait`, `maxWait`, concurrency, instance and timeout settings of the queue.
- How a batch that throws is handled (it is logged and its promises resolve, as today).
- Merging, publishing to npm, and bumping emberflow in baisic-topics `functions/`. Each
  needs aris's explicit approval.

## Steps

1. In `src/utils/functions.ts`, delete the early-fire check, and `lastTimeCalled`, which
   nothing else uses. The check protects nothing: every call clears the pending timer
   before arming its own, so a timer that fires is always the newest one. Rescheduling
   instead of returning would also work, but keeps a wall-clock comparison that is not
   needed and could wait a long time after a large backward clock adjustment.
2. Bump `package.json` and `package-lock.json` to 2.5.1.

## Tests

In `src/tests/utils/functions.test.ts`:

- the clock reads 1 ms short when the timer fires: the batch runs once and the promise
  resolves, with and without a reducer;
- the clock moves back a minute before the timer fires: same result;
- 80 messages in one batch, no later message, clock 1 ms short: one run containing all
  80, and all 80 promises resolve;
- a call made during the wait still postpones the run (one run, `wait` after the last call).

The first three must fail on the current code. The existing `debounce` tests must pass
unchanged. The real-timer reproduction above must report 0 stranded calls.

## Local checks

`npm ci && npm run check && npm run build`

## Versioning and gating

Patch bump, 2.5.0 to 2.5.1. No public API, config or data change, so README stays as is.
The fix reaches production only after an npm publish, a version bump in baisic-topics
`functions/` and a Functions deploy.
