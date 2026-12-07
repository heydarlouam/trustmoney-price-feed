export const ENGINE_TOKEN_MIN_LENGTH = 32;

export function hasConfiguredEngineToken(token: string | undefined): token is string {
  return typeof token === "string" && token.length >= ENGINE_TOKEN_MIN_LENGTH;
}

export function verifyEngineBearerToken(
  authorization: string | null,
  expectedToken: string | undefined,
): boolean {
  if (!hasConfiguredEngineToken(expectedToken)) return false;
  if (!authorization?.startsWith("Bearer ")) return false;
  const provided = authorization.slice("Bearer ".length);
  if (provided.length !== expectedToken.length) return false;
  let difference = 0;
  for (let index = 0; index < provided.length; index++) {
    difference |= provided.charCodeAt(index) ^ expectedToken.charCodeAt(index);
  }
  return difference === 0;
}
