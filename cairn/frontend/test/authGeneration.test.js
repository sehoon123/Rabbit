import assert from "node:assert/strict";
import test from "node:test";

import {
  createAuthGenerationController,
  createAuthProbeController,
  executeAuthFencedDelete,
} from "../src/authGeneration.js";


test("delayed status effects are rejected after another actor or a new same-actor login", () => {
  const auth = createAuthGenerationController();
  auth.admitActor("user-a");
  const firstSession = auth.capture();
  const effects = [];
  const applyCompletion = () => {
    if (auth.isCurrent(firstSession)) effects.push("toast-and-refresh");
  };

  auth.admitActor("user-b");
  applyCompletion();
  assert.equal(auth.isCurrent(firstSession), false);

  auth.admitActor("user-a");
  applyCompletion();
  assert.equal(auth.isCurrent(firstSession), false);
  assert.deepEqual(effects, []);
  assert.equal(auth.isCurrent(auth.capture()), true);
});


test("logout is single-flight, blocks login admission, and keeps its generation advanced on failure", async () => {
  const auth = createAuthGenerationController();
  auth.admitActor("user-a");
  const beforeLogout = auth.capture();
  const ticket = auth.beginLogout();

  assert.ok(ticket);
  assert.equal(auth.beginLogout(), null);
  assert.equal(auth.canAdmitActor(), false);
  assert.equal(auth.admitActor("user-b"), null);
  assert.equal(await auth.confirm({ title: "Delete during logout" }), false);
  assert.equal(auth.completeLogout(ticket, false), true);
  assert.equal(auth.canAdmitActor(), true);
  assert.equal(auth.capture().actorId, "user-a");
  assert.equal(auth.isCurrent(beforeLogout), false);
});


test("auth probes are single-flight and obsolete success or failure cannot replace a newer actor", async () => {
  const auth = createAuthGenerationController();
  const pending = [];
  const probes = createAuthProbeController(auth, () => new Promise((resolve, reject) => {
    pending.push({ resolve, reject });
  }));

  const first = probes.load();
  assert.strictEqual(probes.load(), first);
  assert.equal(pending.length, 1);
  auth.admitActor("user-b");
  pending.shift().resolve({ id: "user-a" });
  assert.equal((await first).accepted, false);
  assert.equal(auth.capture().actorId, "user-b");

  const failed = probes.load();
  auth.admitActor("user-c");
  pending.shift().reject(new Error("old 401"));
  assert.equal((await failed).accepted, false);
  assert.equal(auth.capture().actorId, "user-c");
});


test("a post-login probe waits for an older probe before sending", async () => {
  const auth = createAuthGenerationController();
  const pending = [];
  const probes = createAuthProbeController(auth, () => new Promise((resolve) => {
    pending.push(resolve);
  }));

  const boot = probes.load();
  const afterLogin = probes.loadAfterAuthMutation();
  assert.equal(pending.length, 1);
  pending.shift()({ id: "user-a" });
  await boot;
  await Promise.resolve();
  assert.equal(pending.length, 1);
  pending.shift()({ id: "user-b" });

  assert.deepEqual(await afterLogin, {
    accepted: true,
    user: { id: "user-b" },
  });
  assert.equal(auth.capture().actorId, "user-b");
});


test("an old confirmed delete discards only its origin command and cannot affect the new actor UI", async () => {
  const auth = createAuthGenerationController();
  auth.admitActor("user-a");
  const snapshot = auth.capture();
  let finishDelete;
  const discarded = [];
  const ui = { actor: "user-a", draft: "", route: "project-a", toasts: [] };

  const deletion = executeAuthFencedDelete(auth, snapshot, {
    actorId: "user-a",
    projectId: "project-a",
    send: () => new Promise((resolve) => { finishDelete = resolve; }),
    discard: (...identity) => discarded.push(identity),
    onCurrentSuccess: () => {
      ui.toasts.push("deleted");
      ui.route = "projects";
    },
    onCurrentError: () => ui.toasts.push("failed"),
  });

  auth.admitActor("user-b");
  ui.actor = "user-b";
  ui.draft = "B unsaved draft";
  ui.route = "project-b";
  finishDelete();

  assert.equal(await deletion, false);
  assert.deepEqual(discarded, [["user-a", "project-a"]]);
  assert.deepEqual(ui, {
    actor: "user-b",
    draft: "B unsaved draft",
    route: "project-b",
    toasts: [],
  });
});


test("an auth generation change cancels confirmation and stale confirm cannot return true", async () => {
  let visibleConfirmation = null;
  const auth = createAuthGenerationController((confirmation) => {
    visibleConfirmation = confirmation;
  });
  auth.admitActor("user-a");
  const result = auth.confirm({ title: "Delete A" });

  assert.equal(visibleConfirmation.options.title, "Delete A");
  auth.admitActor("user-b");
  assert.equal(visibleConfirmation, null);
  assert.equal(await result, false);

  const stale = auth.confirm({ title: "Delete B" });
  auth.admitActor("user-b");
  assert.equal(auth.resolveConfirmation(true), false);
  assert.equal(await stale, false);
});
