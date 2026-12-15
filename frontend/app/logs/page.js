import { redirect } from "next/navigation";
import { getSessionUser } from "../../lib/auth";
import LogsExplorerClient from "./LogsExplorerClient";

export const dynamic = "force-dynamic";
export const metadata = { title: "Logs Explorer — AI Gateway Observability" };

export default async function LogsPage() {
  const user = await getSessionUser();
  if (!user) redirect("/login");
  return <LogsExplorerClient email={user.email} />;
}
