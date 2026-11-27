import assert from "node:assert/strict";
import test from "node:test";

import { createAuthGenerationController } from "../src/authGeneration.js";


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
