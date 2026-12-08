/**
 * Fail-closed authorization for the two surfaces of the Price Worker.
 *
 * These are pure functions on purpose: the security path is the one piece that
 * must never regress silently, and a Durable Object integration test is the only
 * other place it could be exercised. `src/index.ts` keeps the HTTP plumbing.
 */

export const MINIMUM_DOWNSTREAM_TOKEN_LENGTH = 32;

/**
 * Compare without short-circuiting. A rejected token must not reveal how many
 * leading characters matched, so every character position is always visited.
 */
export function constantTimeEquals(left: string, right: string): boolean {
  const length = Math.max(left.length, right.length);
  let difference = left.length ^ right.length;
  for (let index = 0; index < length; index += 1) {
    difference |=
      (left.charCodeAt(index) || 0) ^ (right.charCodeAt(index) || 0);
  }
  return difference === 0;
}

/**
 * Admin/operational routes accept only an explicitly configured token. An
 * unconfigured `TEST_TOKEN` disables them entirely rather than opening them.
 */
export function adminTokenAccepted(
  providedToken: string | null,
  testToken: string | undefined,
): boolean {
  return (
    typeof testToken === "string" &&
    testToken.length > 0 &&
    providedToken !== null &&
    constantTimeEquals(providedToken, testToken)
  );
}

/**
 * Protocol v1 is fail-closed: without a configured downstream token the Worker
 * never accepts a trading-consumer connection, because the Engine would then
 * reject its own handshake anyway and no delivery continuity could be proven.
 *
 * Returns `null` when the request is authorized, otherwise the exact denial
 * response the caller must return unchanged.
 */
export function authorizeDownstream(
  authorizationHeader: string | null,
  configuredToken: string,
): Response | null {
  if (configuredToken.length === 0) {
    return Response.json(
      { error: "downstream_token_not_configured" },
      { status: 503 },
    );
  }
  if (configuredToken.length < MINIMUM_DOWNSTREAM_TOKEN_LENGTH) {
    return Response.json(
      { error: "downstream_token_too_short" },
      { status: 503 },
    );
  }
  const provided = authorizationHeader ?? "";
  if (!constantTimeEquals(provided, `Bearer ${configuredToken}`)) {
    return Response.json({ error: "unauthorized" }, { status: 401 });
  }
  return null;
}
