import { redirect } from "next/navigation";
import { getSessionUser } from "../../lib/auth";
import DashboardClient from "./DashboardClient";

export const dynamic = "force-dynamic";

export const metadata = { title: "Dashboard — AI Gateway Observability" };

export default async function DashboardPage() {
  const user = await getSessionUser();
  if (!user) {
    redirect("/login");
  }
  return <DashboardClient email={user.email} />;
}
