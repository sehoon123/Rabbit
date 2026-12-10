import assert from "node:assert/strict";
import test from "node:test";

import { createTranslator, resolveLocalizedMessage } from "../src/i18n/core.js";
import {
  PROJECT_REOPEN_DESCRIPTION_SEED,
  buildProjectReopenRequest,
  buildProjectStatusRequest,
  createProjectStatusController,
  createProjectStatusRefreshRegistry,
  createTextActionDraftController,
  projectStatusSessionExpiredToast,
  projectStatusUpdatedToast,
  prepareProjectStatusSubmission,
  prepareProjectSubmission,
  prepareSubmission,
  projectIdFromCreation,
  projectStatusErrorToast,
  validateProjectStatusResponse,
} from "../src/projectSubmission.js";


test("the actual reopen draft controller keeps persisted evidence locale-independent", () => {
  const expectedBody = {
    description: "补充验证或重新探索",
    creator: "Human",
  };
  const untouchedByLocale = {};

  for (const locale of ["ko-KR", "en"]) {
    const t = createTranslator(locale);
    const draft = createTextActionDraftController(
      PROJECT_REOPEN_DESCRIPTION_SEED,
      () => "reopen-key",
    );
    const prepared = draft.prepare();
    const request = buildProjectReopenRequest("project-a", prepared.text);
    untouchedByLocale[locale] = { prepared, request };

    assert.equal(prepared.text, PROJECT_REOPEN_DESCRIPTION_SEED);
    assert.equal(prepared.submission.signature, JSON.stringify({ text: PROJECT_REOPEN_DESCRIPTION_SEED }));
    assert.equal(prepared.submission.key, "reopen-key");
    assert.deepEqual(request, {
      path: "/projects/project-a/reopen",
      options: { method: "POST", body: expectedBody },
    });
    assert.equal(t("common.cancel"), locale === "ko-KR" ? "취소" : "Cancel");
  }

  assert.deepEqual(untouchedByLocale["ko-KR"], untouchedByLocale.en);

  const openDraft = createTextActionDraftController(PROJECT_REOPEN_DESCRIPTION_SEED, () => "edited-key");
  openDraft.setText("사용자가 편집한 raw draft");
  const koreanChrome = {
    label: createTranslator("ko-KR")("projects.reopenReason"),
    cancel: createTranslator("ko-KR")("common.cancel"),
  };
  const englishChrome = {
    label: createTranslator("en")("projects.reopenReason"),
    cancel: createTranslator("en")("common.cancel"),
  };

  assert.notDeepEqual(koreanChrome, englishChrome);
  assert.equal(openDraft.getText(), "사용자가 편집한 raw draft");
  const firstSubmit = openDraft.prepare();
  const afterLocaleRerender = openDraft.prepare();
  assert.strictEqual(afterLocaleRerender.submission, firstSubmit.submission);
  assert.equal(afterLocaleRerender.text, "사용자가 편집한 raw draft");
  assert.equal(afterLocaleRerender.submission.key, "edited-key");
});


test("project status toasts resolve after a delayed locale switch and have fresh identity", () => {
  const rawErrorToast = projectStatusErrorToast(new Error("raw server detail"));
  const fallbackToast = projectStatusErrorToast(new Error());
  const firstSuccess = projectStatusUpdatedToast();
  const secondSuccess = projectStatusUpdatedToast();

  assert.notStrictEqual(firstSuccess, secondSuccess);
  assert.equal(resolveLocalizedMessage(firstSuccess, createTranslator("en")), "Project status updated");
  assert.equal(resolveLocalizedMessage(projectStatusSessionExpiredToast(), createTranslator("en")), "Your session has expired. Sign in again.");
  assert.equal(resolveLocalizedMessage(fallbackToast, createTranslator("en")), "Operation failed");
  assert.equal(resolveLocalizedMessage(secondSuccess, createTranslator("ko-KR")), "프로젝트 상태를 업데이트했습니다");
  assert.equal(resolveLocalizedMessage(rawErrorToast, createTranslator("ko-KR")), "raw server detail");
});


test("project create body and receipt signature are unchanged after a locale switch", async () => {
  const { buildProjectCreateBody } = await import("../src/projectSubmission.js");
  const form = Object.freeze({
    title: "원문 제목 {title}",
    origin: " https://example.test/a?b=1 \n원문 시작점",
    goal: "원문 목표\n保留原文",
    hints: " 첫 힌트 \n\nhttps://example.test/hint \n 原始提示 ",
  });
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  const koBody = buildProjectCreateBody(form);
  const submission = prepareProjectSubmission(null, koBody, () => "project-create-key");
  assert.notEqual(ko("projects.created"), en("projects.created"));
  const enBody = buildProjectCreateBody(form);
  assert.deepEqual(koBody, enBody);
  assert.deepEqual(enBody, {
    title: form.title,
    origin: form.origin,
    goal: form.goal,
    hints: [
      { content: "첫 힌트", creator: "Human" },
      { content: "https://example.test/hint", creator: "Human" },
      { content: "原始提示", creator: "Human" },
    ],
  });
  assert.deepEqual(submission, { key: "project-create-key", signature: JSON.stringify(enBody) });
  assert.strictEqual(prepareProjectSubmission(submission, enBody, () => "unexpected-new-key"), submission);
});

test("workspace hint keeps raw content and an exact receipt request across locale switches", async () => {
  const { buildProjectHintRequest } = await import("../src/projectSubmission.js");
  const content = "  원문 힌트\nhttps://example.test/a/b?x={count}\n原文  ";
  const draft = createTextActionDraftController(content, () => "hint-key");
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  const before = draft.prepare();
  const request = buildProjectHintRequest("project-원문", before.text, before.submission.key);
  assert.notEqual(ko("workspace.hintAdded"), en("workspace.hintAdded"));
  const after = draft.prepare();
  assert.strictEqual(after.submission, before.submission);
  assert.equal(after.submission.signature, JSON.stringify({ text: content }));
  assert.deepEqual(buildProjectHintRequest("project-원문", after.text, after.submission.key), request);
  assert.deepEqual(request, {
    path: "/projects/project-원문/hints",
    options: {
      method: "POST",
      body: { content, creator: "Human" },
      headers: { "Idempotency-Key": "hint-key" },
      receiptBacked: true,
    },
  });
});

function assertReceiptMessageInBothLocales(error) {
  const descriptor = projectStatusErrorToast(error);
  assert.equal(resolveLocalizedMessage(descriptor, createTranslator("en")), "The server response is incomplete. Retry with the original submission.");
  assert.equal(resolveLocalizedMessage(descriptor, createTranslator("ko-KR")), "서버 응답이 완전하지 않습니다. 원래 제출 내용으로 다시 시도하세요.");
}


test("an unreadable committed response keeps the key for an unchanged retry", () => {
  const body = { title: "Rabbit", origin: "start", goal: "finish", hints: [] };
  const pending = prepareProjectSubmission(null, body, () => "submission-1");

  assert.throws(() => projectIdFromCreation(null), (error) => {
    assert.ok(error instanceof Error);
    assert.equal(error.message, "");
    assert.equal(error.messageKey, "api.incompleteReceipt");
    assert.equal(error.uncertain, undefined);
    assertReceiptMessageInBothLocales(error);
    return true;
  });
  const retry = prepareProjectSubmission(pending, body, () => "submission-2");

  assert.strictEqual(retry, pending);
  assert.equal(retry.key, "submission-1");
});


test("an unchanged text action keeps its submission key after failure", () => {
  const pending = prepareSubmission(null, { text: "evidence" }, () => "hint-key-1");
  const retry = prepareSubmission(pending, { text: "evidence" }, () => "hint-key-2");

  assert.strictEqual(retry, pending);
  assert.equal(retry.key, "hint-key-1");
});


test("project status uses a query parameter and accepts the successful response without an epoch change", async () => {
  const controller = createProjectStatusController();
  const pending = controller.create("user-a", "project-a", "stopped", () => "status-1");
  const requests = [];
  const response = { id: "project-a", status: "stopped", project_epoch: 4 };

  const submitted = await controller.submit("user-a", pending, async (request) => {
    requests.push(request);
    return response;
  });

  assert.deepEqual(requests, [{
    path: "/projects/project-a/status?status=stopped",
    options: { method: "PUT" },
  }]);
  assert.equal(submitted.started, true);
  assert.strictEqual(submitted.result, response);
  assert.equal(controller.getPending("user-a", "project-a"), undefined);
});


test("project status response accepts a simple successful payload", () => {
  const command = prepareProjectStatusSubmission(
    null,
    "user-a",
    "project-a",
    "active",
    () => "status-1",
  );
  assert.equal(buildProjectStatusRequest(command).path, "/projects/project-a/status?status=active");
  assert.equal(validateProjectStatusResponse(null, command), null);
  assert.equal(validateProjectStatusResponse("ok", command), "ok");
});


test("project status controller keeps uncertain commands and clears definitive failures", async () => {
  for (const status of [401, 403, 500]) {
    const controller = createProjectStatusController();
    const pending = controller.create("user-a", `keep-${status}`, "stopped", () => `key-${status}`);
    const error = Object.assign(new Error(`HTTP ${status}`), { status });
    await assert.rejects(controller.submit("user-a", pending, async () => { throw error; }), error);
    assert.strictEqual(controller.getPending("user-a", `keep-${status}`), pending);
  }
  for (const status of [404, 409, 422]) {
    const controller = createProjectStatusController();
    const pending = controller.create("user-a", `clear-${status}`, "stopped", () => `key-${status}`);
    const error = Object.assign(new Error(`HTTP ${status}`), { status });
    await assert.rejects(controller.submit("user-a", pending, async () => { throw error; }), error);
    assert.equal(controller.getPending("user-a", `clear-${status}`), undefined);
  }
});


test("project status controller refuses overlapping or replacement commands", async () => {
  const controller = createProjectStatusController();
  const first = controller.create("user-a", "project-a", "stopped", () => "status-1");
  assert.equal(controller.create("user-a", "project-a", "active", () => "status-2"), null);
  let finish;
  const inFlight = controller.submit("user-a", first, () => new Promise((resolve) => { finish = resolve; }));
  assert.equal(controller.isInFlight("user-a", "project-a"), true);
  assert.deepEqual(await controller.submit("user-a", first, async () => null), { started: false });
  finish({ id: "project-a", status: "stopped" });
  await inFlight;
  assert.equal(controller.isInFlight("user-a", "project-a"), false);
});


test("project refresh sequences remain scoped by actor and project", () => {
  const registry = createProjectStatusRefreshRegistry();
  const x = registry.publish("user-a", "project-x");
  const y = registry.publish("user-a", "project-y", { confirmed: true });
  assert.ok(y > x);
  assert.equal(registry.getProjectSequence("user-a", "project-x"), x);
  assert.equal(registry.getProjectSequence("user-a", "project-y"), y);
  assert.equal(registry.getActorSequence("user-a"), y);
  assert.equal(registry.getActorConfirmationSequence("user-a"), y);
  assert.equal(registry.getActorSequence("user-b"), 0);
});


test("changing the request body creates a new logical submission key", () => {
  const first = prepareProjectSubmission(
    null,
    { title: "first", origin: "start", goal: "finish" },
    () => "submission-1",
  );
  const changed = prepareProjectSubmission(
    first,
    { title: "second", origin: "start", goal: "finish" },
    () => "submission-2",
  );

  assert.equal(changed.key, "submission-2");
  assert.equal(projectIdFromCreation({ project: { id: "proj_001" } }), "proj_001");
});
