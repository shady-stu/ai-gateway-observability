import { getSessionUser } from "../../../lib/auth";
import { getDashboardData } from "../../../lib/queries";

export async function GET() {
  const user = await getSessionUser();
  if (!user) {
    return Response.json({ error: "Unauthorized" }, { status: 401 });
  }
  try {
    const data = await getDashboardData();
    return Response.json(data);
  } catch {
    // Generic client-facing message: server details (env names, URIs) stay
    // in server logs, never in the browser payload.
    return Response.json(
      { error: "Dashboard data is temporarily unavailable. Please retry." },
      { status: 500 }
    );
  }
}
