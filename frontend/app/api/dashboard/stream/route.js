import { getDb, COLLECTIONS } from "../../../../lib/mongodb";
import { getSessionUser } from "../../../../lib/auth";

export const dynamic = "force-dynamic";
export const runtime = "nodejs";

// Server-sent events derived from MongoDB Atlas change streams. The browser
// never connects to Kafka: Spark writes documents, the watcher emits a small
// "which sections changed" notification, and the client refetches only those
// sections from /api/dashboard?section=...
export async function GET(request) {
  const user = await getSessionUser();
  if (!user) return new Response("Unauthorized", { status: 401 });

  const db = await getDb();
  const encoder = new TextEncoder();
  let watcher = null;
  let heartbeat = null;
  let burstTimer = null;
  let closed = false;
  let controllerRef = null;
  let resumeToken = null;
  let errorStreak = 0;

  const send = (event, data) => {
    if (closed || !controllerRef) return;
    try {
      controllerRef.enqueue(
        encoder.encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`),
      );
    } catch {
      closeAll();
    }
  };

  const pending = new Set();
  const flush = () => {
    burstTimer = null;
    if (pending.has("analytics")) send("analytics", { sections: ["traffic", "models", "tenants", "endpoints"] });
    if (pending.has("logs")) send("logs", { sections: ["logs"] });
    if (pending.has("problems")) send("problems", { sections: ["problems"] });
    pending.clear();
  };

  const schedule = (kind) => {
    // Coalesce bursts: many raw-log writes in the same window produce one push.
    pending.add(kind);
    if (!burstTimer) burstTimer = setTimeout(flush, 250);
  };

  const openWatcher = () => {
    if (closed) return;
    const options = { fullDocument: "updateLookup", maxAwaitTimeMS: 1000 };
    if (resumeToken && errorStreak === 0) options.resumeAfter = resumeToken;
    try {
      watcher = db.watch([], options);
      watcher.on("change", (change) => {
        const collection = change?.ns?.coll;
        if (collection === COLLECTIONS.metrics) {
          schedule("analytics");
        } else if (collection === COLLECTIONS.raw) {
          schedule("logs");
          schedule("problems");
        }
      });
      watcher.on("error", () => {
        resumeToken = watcher?.resumeToken ?? resumeToken;
        try { watcher?.close(); } catch { /* already closed */ }
        watcher = null;
        if (closed) return;
        errorStreak += 1;
        // A resume token can become invalid after oplog rotation; retry once
        // without it, then let EventSource reconnect if the DB is down.
        if (errorStreak > 2) {
          resumeToken = null;
          errorStreak = 0;
        }
        setTimeout(openWatcher, 1000);
      });
      watcher.on("end", () => {
        if (closed) return;
        try { watcher?.close(); } catch { /* no-op */ }
        watcher = null;
        setTimeout(openWatcher, 1000);
      });
    } catch {
      if (!closed) setTimeout(openWatcher, 2000);
    }
  };

  const closeAll = () => {
    if (closed) return;
    closed = true;
    if (burstTimer) clearTimeout(burstTimer);
    if (heartbeat) clearInterval(heartbeat);
    try { watcher?.close(); } catch { /* no-op */ }
    watcher = null;
    try { controllerRef?.close(); } catch { /* no-op */ }
  };

  const stream = new ReadableStream({
    start(controller) {
      controllerRef = controller;
      controller.enqueue(encoder.encode("event: ready\ndata: {}\n\n"));
      heartbeat = setInterval(() => {
        if (closed || !controllerRef) return;
        try { controllerRef.enqueue(encoder.encode(": heartbeat\n\n")); }
        catch { closeAll(); }
      }, 15000);
      openWatcher();
    },
    cancel() { closeAll(); },
  });

  request.signal?.addEventListener("abort", closeAll);
  return new Response(stream, {
    headers: {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    },
  });
}
