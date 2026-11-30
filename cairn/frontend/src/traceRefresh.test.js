import test from "node:test";
import assert from "node:assert/strict";

import { startBoundedTraceRefresh } from "./traceRefresh.js";


test("post-Stop refresh observes a trace that appears after project status settles", async () => {
  const scheduled = [];
  const delays = [];
  let calls = 0;
  let traceVisible = false;
  const stop = startBoundedTraceRefresh(
    async () => {
      calls += 1;
      if (calls === 3) traceVisible = true;
    },
    {
      delayMs: 2000,
      maxAttempts: 8,
      schedule(callback, delay) {
        scheduled.push(callback);
        delays.push(delay);
        return callback;
      },
      cancel() {},
    },
  );

  while (scheduled.length) {
    await scheduled.shift()();
  }
  stop();

  assert.equal(traceVisible, true);
  assert.equal(calls, 8);
  assert.deepEqual(delays, Array(8).fill(2000));
});


test("post-Stop refresh can be cancelled before its first attempt", async () => {
  const scheduled = [];
  let calls = 0;
  const stop = startBoundedTraceRefresh(
    async () => { calls += 1; },
    {
      schedule(callback) {
        scheduled.push(callback);
        return callback;
      },
      cancel() {},
    },
  );

  stop();
  await scheduled.shift()();

  assert.equal(calls, 0);
});
