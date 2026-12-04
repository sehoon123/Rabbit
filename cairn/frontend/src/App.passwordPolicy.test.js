import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { isValidPasswordLength } from "./utils.js";

const app = readFileSync(new URL("./App.jsx", import.meta.url), "utf8");
function submitCheck(component, startAt, endAt, bindings) {
  const start = app.indexOf(startAt, app.indexOf(`function ${component}(`));
  const end = app.indexOf(endAt, start);
  assert.ok(start >= 0 && end > start);
  return new Function(...Object.keys(bindings), `${app.slice(start, end)}\nreturn canSubmit;`)(...Object.values(bindings));
}
function authCanSubmit(password, mode = "register") {
  return submitCheck("AuthPage", "const isRegister =", "const submitLabel =", {
    isValidPasswordLength, mode, form: { username: "alice", password, confirm_password: password, captcha_answer: "4" },
    captcha: { captcha_id: "challenge" }, cooldownUntil: 0, clock: 1, loading: false, captchaLoading: false,
  });
}
function changeCanSubmit(password) {
  return submitCheck("PasswordModal", "const rules =", "const submit =", {
    isValidPasswordLength, form: { current_password: "old", new_password: password, confirm_password: password },
    saving: false, t: (key) => key,
  });
}

test("signup and change enforce 72 UTF-8 bytes before enabling submit, without truncating the credential", () => {
  for (const password of ["한".repeat(25), "Aa1!" + "x".repeat(69), "Aa1!" + "한".repeat(23)]) {
    assert.equal(authCanSubmit(password), false);
    assert.equal(changeCanSubmit(password), false);
  }
  const boundary = "Aa1!xy" + "한".repeat(22);
  assert.equal(authCanSubmit("한".repeat(24)), true);
  assert.equal(authCanSubmit(boundary), true);
  assert.equal(changeCanSubmit(boundary), true);
  assert.equal(authCanSubmit("😀".repeat(7)), false, "eight code points, not eight UTF-16 units");
  assert.equal(changeCanSubmit("Aa1!😀😀😀"), false);
  assert.equal(authCanSubmit("short", "login"), true, "the write policy does not change login");
});
