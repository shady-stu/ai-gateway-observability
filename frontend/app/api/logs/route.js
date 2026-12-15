import { getSessionUser } from "../../../lib/auth";
import { searchLogs } from "../../../lib/logs";

export const dynamic = "force-dynamic";
export const runtime = "nodejs";

export async function GET(request) {
  const user = await getSessionUser();
  if (!user) return Response.json({ error: "Unauthorized" }, { status: 401 });
  try {
    const params = Object.fromEntries(new URL(request.url).searchParams.entries());
    return Response.json(await searchLogs(params));
  } catch {
    return Response.json(
      { error: "Log search is temporarily unavailable." },
      { status: 500 },
    );
  }
}
