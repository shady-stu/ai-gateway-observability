import { MongoClient } from "mongodb";

// Server-only: this module is imported by API routes / Server Components.
// The connection string comes from MONGODB_URI (.env.local) — never hardcode it.
const dbName = process.env.MONGODB_DB || "ai_gateway";

let clientPromise;

export async function getDb() {
  if (!clientPromise) {
    const uri = process.env.MONGODB_URI;
    if (!uri) {
      throw new Error(
        "MONGODB_URI is not set. Copy .env.local.example to .env.local and fill it in."
      );
    }
    clientPromise = new MongoClient(uri, {
      serverSelectionTimeoutMS: 15000,
    }).connect();
  }
  const client = await clientPromise;
  return client.db(dbName);
}

// Same collections the Spark pipeline writes to (see backend AppConfig).
export const COLLECTIONS = {
  metrics: "minute_usage_metrics",
  raw: "raw_request_logs",
};
