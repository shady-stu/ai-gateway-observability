/* Poll /api/dashboard until hasData becomes true; print elapsed seconds. */
const BASE = "http://localhost:3000";
(async () => {
  const t0 = Date.now();
  let login = null;
  for (let i = 0; i < 40; i++) {
    try {
      login = await fetch(BASE + "/api/auth/login", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ email: "demo@ai-gateway.local", password: "demo1234" }),
      });
      if (login.ok) break;
    } catch {}
    await new Promise((r) => setTimeout(r, 2000));
  }
  if (!login || !login.ok) { console.error("login failed"); process.exitCode = 1; return; }
  const cookie = login.headers.get("set-cookie");
  for (let i = 0; i < 60; i++) {
    const res = await fetch(BASE + "/api/dashboard", { headers: { cookie } });
    const d = await res.json().catch(() => ({}));
    const elapsed = Math.round((Date.now() - t0) / 1000);
    if (d.hasData) {
      console.log(JSON.stringify({
        elapsedSeconds: elapsed,
        points: (d.series || []).filter((p) => p.requests != null).length,
        requests: d.totals?.requests,
        tenants: (d.tenants || []).length,
        logs: (d.recentLogs || []).length,
        latestEnd: d.latestWindow?.end,
      }, null, 2));
      return;
    }
    if (i % 3 === 0) console.log(`t+${elapsed}s: hasData=false logs=${(d.recentLogs || []).length}`);
    await new Promise((r) => setTimeout(r, 10000));
  }
  console.error("TIMEOUT: no data after 10 minutes");
  process.exitCode = 1;
})().catch((e) => { console.error(e); process.exitCode = 1; });
