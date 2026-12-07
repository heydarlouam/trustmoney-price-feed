import assert from "node:assert/strict";
import test from "node:test";
import { hasConfiguredEngineToken, verifyEngineBearerToken } from "../src/auth.ts";

const token = "0123456789abcdef0123456789abcdef";

test("requires a configured Engine token of at least 32 characters", () => {
  assert.equal(hasConfiguredEngineToken(undefined), false);
  assert.equal(hasConfiguredEngineToken("short-token"), false);
  assert.equal(hasConfiguredEngineToken(token), true);
});

test("accepts only the exact Bearer token", () => {
  assert.equal(verifyEngineBearerToken(null, token), false);
  assert.equal(verifyEngineBearerToken("Basic " + token, token), false);
  assert.equal(verifyEngineBearerToken("Bearer wrong-token", token), false);
  assert.equal(verifyEngineBearerToken("Bearer " + token, token), true);
  assert.equal(verifyEngineBearerToken("Bearer " + token, undefined), false);
});
