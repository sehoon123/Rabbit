import test from "node:test";
import assert from "node:assert/strict";
import { setImmediate } from "node:timers/promises";

import { createSerialReadGate } from "./projectLifecycle.js";
import { startBoundedTraceRefresh, startSerialRefresh } from "./traceRefresh.js";


test("lifecycle polling waits for each response and stops only after cleanup settles", async () => {
  const scheduled = [];
  let finishFirst;
  let calls = 0;
  const stop = startSerialRefresh(() => {
    calls += 1;
    if (calls === 1) return new Promise((resolve) => { finishFirst = resolve; });
    if (calls === 2) throw new Error("temporary read failure");
    return calls < 10;
  }, {
    schedule(callback) { scheduled.push(callback); return callback; },
    cancel() {},
  });

  const firstRequest = scheduled.shift()();
  assert.equal(scheduled.length, 0, "no second read while a slow one is pending");
  finishFirst(true);
  await firstRequest;
  for (let attempt = 2; attempt <= 10; attempt += 1) await scheduled.shift()();
  assert.equal(calls, 10);
  assert.equal(scheduled.length, 0, "cleanup resolved: no more polling");
  stop();
});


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


test("the stopped trace timer waits for the trace-list read from lifecycle settlement", async () => {
  const gate = createSerialReadGate();
  const scheduled = [];
  let finishFirst;
  const firstRead = new Promise((resolve) => { finishFirst = resolve; });
  let calls = 0;
  const loadExecutionTraces = () => gate.run(() => (++calls === 1 ? firstRead : undefined));
  const stop = startBoundedTraceRefresh(loadExecutionTraces, {
    maxAttempts: 1,
    schedule(callback) { scheduled.push(callback); return callback; },
    cancel() {},
  });

  const settlement = loadExecutionTraces();
  const tick = scheduled.shift()();
  await setImmediate();
  assert.equal(calls, 1, "the timer must not issue a second GET while settlement is reading");

  finishFirst();
  await Promise.all([settlement, tick]);
  assert.equal(calls, 2, "the queued timer read runs after settlement");
  stop();
});


test("post-Stop refresh cancels the scheduled handle before its first attempt", async () => {
  const scheduled = [];
  const cancelled = [];
  let calls = 0;
  const stop = startBoundedTraceRefresh(
    async () => { calls += 1; },
    {
      schedule(callback) {
        scheduled.push(callback);
        return callback;
      },
      cancel(handle) { cancelled.push(handle); },
    },
  );

  const handle = scheduled.shift();
  stop();
  assert.deepEqual(cancelled, [handle]);
  await handle();

  assert.equal(calls, 0);
});


test("post-Stop refresh does not reschedule after cancellation during a read", async () => {
  const scheduled = [];
  let finishRead;
  const read = new Promise((resolve) => { finishRead = resolve; });
  let calls = 0;
  const stop = startBoundedTraceRefresh(() => {
    calls += 1;
    return read;
  }, {
    schedule(callback) { scheduled.push(callback); return callback; },
    cancel() {},
  });

  const tick = scheduled.shift()();
  assert.equal(calls, 1);
  stop();
  finishRead();
  await tick;

  assert.equal(scheduled.length, 0);
});
