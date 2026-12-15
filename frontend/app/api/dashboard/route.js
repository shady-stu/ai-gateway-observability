import { getSessionUser } from "../../../lib/auth";
import { getDashboardData, getDashboardSections } from "../../../lib/queries";

export async function GET(request) {
  const user = await getSessionUser();
  if (!user) {
    return Response.json({ error: "Unauthorized" }, { status: 401 });
  }
  try {
    // Section-scoped reads are additive: without ?section= the full payload
    // is returned exactly as before (initial load / manual refresh).
    const section = new URL(request.url).searchParams.get("section");
    if (section === "analytics") {
      return Response.json(await getDashboardSections([
        "traffic", "models", "tenants", "endpoints",
      ]));
    }
    if (section === "logs") {
      return Response.json(await getDashboardSections(["logs"]));
    }
    if (section === "problems") {
      return Response.json(await getDashboardSections(["problems"]));
    }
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
