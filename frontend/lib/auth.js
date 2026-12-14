import crypto from "node:crypto";
import { cookies } from "next/headers";

// Demo-only auth (by design): one env-configured account + an HMAC-signed
// httpOnly cookie. There is no user store, registration, or password reset.
// Change DEMO_PASSWORD and AUTH_SECRET in .env.local before any real use.

export const SESSION_COOKIE = "gw_session";
const MAX_AGE_SECONDS = 24 * 60 * 60;

function secret() {
  return process.env.AUTH_SECRET || "dev-only-secret-change-me";
}

export function demoCredentials() {
  return {
    email: (process.env.DEMO_EMAIL || "demo@ai-gateway.local")
      .trim()
      .toLowerCase(),
    password: process.env.DEMO_PASSWORD || "demo1234",
  };
}

export function checkCredentials(email, password) {
  const demo = demoCredentials();
  return (
    String(email || "").trim().toLowerCase() === demo.email &&
    String(password || "") === demo.password
  );
}

export function createSessionToken() {
  const payload = Buffer.from(
    JSON.stringify({ exp: Date.now() + MAX_AGE_SECONDS * 1000 })
  ).toString("base64url");
  const signature = crypto
    .createHmac("sha256", secret())
    .update(payload)
    .digest("base64url");
  return `${payload}.${signature}`;
}

export function verifySessionToken(token) {
  try {
    if (!token) return false;
    const [payload, signature] = token.split(".");
    if (!payload || !signature) return false;
    const expected = crypto
      .createHmac("sha256", secret())
      .update(payload)
      .digest("base64url");
    const a = Buffer.from(signature);
    const b = Buffer.from(expected);
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return false;
    const { exp } = JSON.parse(Buffer.from(payload, "base64url").toString());
    return typeof exp === "number" && exp > Date.now();
  } catch {
    return false;
  }
}

export async function getSessionUser() {
  const store = await cookies();
  const token = store.get(SESSION_COOKIE)?.value;
  return verifySessionToken(token) ? { email: demoCredentials().email } : null;
}

export function sessionCookieOptions() {
  return {
    httpOnly: true,
    sameSite: "lax",
    path: "/",
    maxAge: MAX_AGE_SECONDS,
    secure: process.env.NODE_ENV === "production",
  };
}
