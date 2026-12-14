import { cookies } from "next/headers";
import {
  checkCredentials,
  createSessionToken,
  sessionCookieOptions,
  SESSION_COOKIE,
} from "../../../../lib/auth";

export async function POST(request) {
  const body = await request.json().catch(() => ({}));
  if (!checkCredentials(body.email, body.password)) {
    return Response.json(
      { error: "Invalid email or password." },
      { status: 401 }
    );
  }
  const store = await cookies();
  store.set(SESSION_COOKIE, createSessionToken(), sessionCookieOptions());
  return Response.json({ ok: true });
}
