import { MongoClient, type Db } from "mongodb";

// --------------------------------------
// GLOBAL CACHED CLIENTS (for Next.js)
// --------------------------------------
let cachedClient: MongoClient | null = null;
let cachedDb: Db | null = null;
let initialized = false; // Prevent duplicate index creation

// --------------------------------------
// CONNECT TO DATABASE (Singleton)
// --------------------------------------
export async function connectToDatabase(): Promise<{ client: MongoClient; db: Db }> {
    if (cachedClient && cachedDb) {
        return { client: cachedClient, db: cachedDb };
    }

    const mongoUri = process.env.MONGODB_URI ?? "mongodb://localhost:27017";
    const dbName = process.env.MONGODB_DB ?? "iot_cloud";

    const client = new MongoClient(mongoUri, {
        maxPoolSize: 20,
        minPoolSize: 2,
        connectTimeoutMS: 10000,
        socketTimeoutMS: 30000,
    });

    try {
        await client.connect();
    } catch (err) {
        console.error("[DB] Initial connection failed:", err);
        throw new Error("MongoDB connection failed");
    }

    const db = client.db(dbName);

    cachedClient = client;
    cachedDb = db;

    if (!initialized) {
        await initializeDatabase(db);
        initialized = true;
    }

    return { client, db };
}

// --------------------------------------
// QUICK ACCESSOR (db only)
// --------------------------------------
export async function getDB(): Promise<Db> {
    const { db } = await connectToDatabase();
    return db;
}

// --------------------------------------
// FIRST-TIME INITIALIZATION (Indexes)
// --------------------------------------
async function initializeDatabase(db: Db) {
    console.log("[DB] Initializing & checking indexes…");

    try {
        // ------------------------------
        // USERS
        // ------------------------------
        await db.collection("users").createIndex({ email: 1 }, { unique: true });

        // ------------------------------
        // PROJECTS
        // ------------------------------
        await db.collection("projects").createIndex({ ownerId: 1 });
        await db.collection("projects").createIndex({ name: 1 });

        // ------------------------------
        // PROJECT USERS (RFID, PIN systems)
        // ------------------------------
        await db.collection("project_users").createIndex({ projectId: 1 });
        await db
            .collection("project_users")
            .createIndex({ projectId: 1, "data.rfidTag": 1 });
        await db
            .collection("project_users")
            .createIndex({ projectId: 1, "data.pin": 1 });

        // ------------------------------
        // DEVICES (IoT)
        // ------------------------------
        await db.collection("devices").createIndex({ projectId: 1 });
        await db.collection("devices").createIndex({ userId: 1 });
        await db.collection("devices").createIndex({ deviceId: 1 }, { unique: true });

        // Speed up device filtering (e.g., online/offline lists)
        await db.collection("devices").createIndex({ status: 1 });

        // ------------------------------
        // DEVICE DATA (Telemetry logs)
        // ------------------------------
        await db
            .collection("device_data")
            .createIndex({ deviceId: 1, timestamp: -1 });

        // Optional: TTL index for old telemetry auto-delete
        // await db.collection("device_data").createIndex(
        //   { timestamp: 1 },
        //   { expireAfterSeconds: 60 * 60 * 24 * 30 } // 30 days
        // );

        // ------------------------------
        // DEVICE TOKENS (JWT or temporary)
        // ------------------------------
        await db.collection("device_tokens").createIndex({ deviceId: 1 });
        await db.collection("device_tokens").createIndex(
            { expiresAt: 1 },
            { expireAfterSeconds: 0 }
        );

        // ------------------------------
        // USER ACTIVITY LOGS (Dashboard)
        // ------------------------------
        await db
            .collection("activity_logs")
            .createIndex({ userId: 1, timestamp: -1 });

        console.log("[DB] Indexes verified successfully.");
    } catch (error) {
        console.warn("[DB] Index creation warning:", error);
    }
}
