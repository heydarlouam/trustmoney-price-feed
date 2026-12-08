import assert from "node:assert/strict";
import test from "node:test";

import {
  MINIMUM_DOWNSTREAM_TOKEN_LENGTH,
  adminTokenAccepted,
  authorizeDownstream,
  constantTimeEquals,
} from "../src/auth.ts";

const TOKEN = "0123456789abcdef0123456789abcdef";
const SHORT_TOKEN = TOKEN.slice(0, MINIMUM_DOWNSTREAM_TOKEN_LENGTH - 1);
const LONGER_TOKEN = `${TOKEN}-and-more`;

test("constant-time comparison only accepts identical strings", () => {
  assert.equal(constantTimeEquals("", ""), true);
  assert.equal(constantTimeEquals(TOKEN, TOKEN), true);
  assert.equal(constantTimeEquals(TOKEN, LONGER_TOKEN), false);
  assert.equal(constantTimeEquals(TOKEN, `${TOKEN.slice(0, -1)}x`), false);
  assert.equal(constantTimeEquals("", TOKEN), false);
  assert.equal(constantTimeEquals("Bearer", "Bearer "), false);
});

test("a missing downstream token configuration refuses every socket with 503", async () => {
  const response = authorizeDownstream(`Bearer ${TOKEN}`, "");
  assert.notEqual(response, null);
  assert.equal(response?.status, 503);
  assert.deepEqual(await response?.json(), {
    error: "downstream_token_not_configured",
  });
});

test("a downstream token shorter than 32 characters refuses every socket with 503", async () => {
  assert.equal(MINIMUM_DOWNSTREAM_TOKEN_LENGTH, 32);

  const response = authorizeDownstream(`Bearer ${SHORT_TOKEN}`, SHORT_TOKEN);
  assert.notEqual(response, null);
  assert.equal(response?.status, 503);
  assert.deepEqual(await response?.json(), {
    error: "downstream_token_too_short",
  });
});

test("a 32 character downstream token is the accepted minimum", () => {
  assert.equal(authorizeDownstream(`Bearer ${TOKEN}`, TOKEN), null);
  assert.equal(authorizeDownstream(`Bearer ${LONGER_TOKEN}`, LONGER_TOKEN), null);
});

test("an unauthenticated socket is refused with 401", async () => {
  for (const header of [null, "", TOKEN, `Bearer ${TOKEN}x`, "Bearer", "Basic abc"]) {
    const response = authorizeDownstream(header, TOKEN);
    assert.notEqual(response, null, `header ${String(header)} must be refused`);
    assert.equal(response?.status, 401);
    assert.deepEqual(await response?.json(), { error: "unauthorized" });
  }
});

test("the scheme literal is part of the credential", () => {
  // The Engine always sends `Bearer <token>`; a bare token is not a bearer token.
  assert.notEqual(authorizeDownstream(TOKEN, TOKEN), null);
  assert.notEqual(authorizeDownstream(`bearer ${TOKEN}`, TOKEN), null);
  assert.equal(authorizeDownstream(`Bearer ${TOKEN}`, TOKEN), null);
});

test("admin routes stay closed when TEST_TOKEN is not configured", () => {
  assert.equal(adminTokenAccepted("local-test-token", undefined), false);
  assert.equal(adminTokenAccepted("local-test-token", ""), false);
  assert.equal(adminTokenAccepted("", undefined), false);
});

test("admin routes accept only the configured token", () => {
  assert.equal(adminTokenAccepted("local-test-token", "local-test-token"), true);
  assert.equal(adminTokenAccepted(null, "local-test-token"), false);
  assert.equal(adminTokenAccepted("", "local-test-token"), false);
  assert.equal(adminTokenAccepted("local-test-tokeN", "local-test-token"), false);
  assert.equal(
    adminTokenAccepted("local-test-token-and-more", "local-test-token"),
    false,
  );
});
