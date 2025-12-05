// lib/websocket.ts
// Optimized WebSocket server for IoT telemetry + control + streaming prefs

import type { IncomingMessage } from "http";
import { WebSocketServer, WebSocket } from "ws";
import { verifyJWT } from "./jwt";

// ===============================
// TYPES
// ===============================

export interface WSMessage {
    type: string;
    data?: any;
    success?: boolean;
    error?: string;
}

type ClientRole = "device" | "dashboard";

interface ClientConnection {
    ws: WebSocket;
    role: ClientRole;
    authenticated: boolean;

    // Identity
    deviceId?: string;
    projectId?: string;
    userId?: string;

    // Dashboard subscription
    subscribedDeviceId?: string;

    // Network
    clientIp?: string;
    localIp?: string;

    // Health
    isAlive: boolean;
    lastMessageAt: number;

    // Rate limiting
    telemetryCountWindow: number;
    telemetryWindowStart: number;
}

// Telemetry entry used for batched inserts
interface TelemetryEntry {
    deviceId: string;
    key: string;
    value: number;
    timestamp: Date;
}

// ===============================
// GLOBALS
// ===============================

const clients = new Map<WebSocket, ClientConnection>();

// Quick lookup: deviceId -> device WebSocket
const deviceSockets = new Map<string, WebSocket>();

// Quick lookup: deviceId -> Set of dashboard WebSockets
const deviceSubscribers = new Map<string, Set<WebSocket>>();

// In-memory latest state: deviceId -> latestData (INCLUDING merged virtualPins)
const deviceLatestState = new Map<string, any>();

export let wss: WebSocketServer | null = null;

// -------- DB cache (avoid repeated dynamic import) --------
import type { Db } from "mongodb";
let cachedDbPromise: Promise<Db> | null = null;

async function getDbCached(): Promise<Db> {
    if (!cachedDbPromise) {
        const { getDB } = await import("./db");
        cachedDbPromise = getDB();
    }
    return cachedDbPromise;
}

// ===============================
// CONFIG CONSTANTS
// ===============================

const WS_PORT_DEFAULT = 3002;
const WS_PATH = "/api/ws";

const MAX_MESSAGE_SIZE_BYTES = 512 * 1024; // 512 KB hard cap
const HEARTBEAT_INTERVAL_MS = 30_000;

const TELEMETRY_BATCH_INTERVAL_MS = 200;
const TELEMETRY_MAX_PER_WINDOW = 200; // per device per 10 sec
const TELEMETRY_WINDOW_MS = 10_000;

// Telemetry batch buffer
const telemetryBuffer: TelemetryEntry[] = [];

// ===============================
// UTIL: Get Client IP
// ===============================
function getClientIp(req: IncomingMessage): string {
    const xfwd = req.headers["x-forwarded-for"];
    if (typeof xfwd === "string") return xfwd.split(",")[0].trim();
    if (Array.isArray(xfwd) && xfwd.length > 0) return xfwd[0].split(",")[0].trim();
    return req.socket.remoteAddress || "unknown";
}

// ===============================
// INIT SERVER
// ===============================
export function initializeWebSocketServer(port = WS_PORT_DEFAULT) {
    if (wss) {
        console.log("[WS] Server already initialized");
        return wss;
    }

    const server = require("http").createServer((req: any, res: any) => {
        res.writeHead(200, { "Content-Type": "text/plain" });
        res.end("IoT WebSocket Server is running");
    });

    wss = new WebSocketServer({
        server,
        path: WS_PATH,
        // basic compression support
        perMessageDeflate: {
            threshold: 1024,
        },
    });

    server.listen(port, "0.0.0.0", () => {
        console.log(`[WS] Server started at ws://0.0.0.0:${port}${WS_PATH}`);
    });

    // Heartbeat / ping-pong
    const heartbeatTimer = setInterval(() => {
        clients.forEach((conn, ws) => {
            if (!conn.isAlive) {
                try {
                    ws.terminate();
                } catch {
                    // ignore
                }
                void handleDisconnect(ws);
                return;
            }
            conn.isAlive = false;
            try {
                ws.ping();
            } catch {
                // ignore
            }
        });
    }, HEARTBEAT_INTERVAL_MS);

    wss!.on("close", () => {
        clearInterval(heartbeatTimer);
    });

    // Telemetry batch flusher
    setInterval(() => {
        void flushTelemetryBuffer();
    }, TELEMETRY_BATCH_INTERVAL_MS);

    wss.on("connection", (ws, req) => {
        const ip = getClientIp(req);

        const conn: ClientConnection = {
            ws,
            role: "dashboard",
            authenticated: false,
            clientIp: ip,
            isAlive: true,
            lastMessageAt: Date.now(),
            telemetryCountWindow: 0,
            telemetryWindowStart: Date.now(),
        };

        clients.set(ws, conn);
        console.log("[WS] Connection from", ip);

        ws.on("pong", () => {
            const c = clients.get(ws);
            if (c) c.isAlive = true;
        });

        ws.on("message", (raw) => {
            // Size guard
            if (
                (typeof raw === "string" && Buffer.byteLength(raw, "utf8") > MAX_MESSAGE_SIZE_BYTES) ||
                (raw instanceof Buffer && raw.byteLength > MAX_MESSAGE_SIZE_BYTES)
            ) {
                console.warn("[WS] Message too large from", ip);
                sendError(ws, "Message too large");
                ws.close();
                return;
            }

            let msg: WSMessage | null = null;
            try {
                const text = typeof raw === "string" ? raw : raw.toString();
                msg = JSON.parse(text);
            } catch (err) {
                console.error("[WS] Invalid JSON:", err);
                sendError(ws, "Invalid JSON");
                return;
            }

            if (!msg) return;

            conn.lastMessageAt = Date.now();
            routeMessage(ws, msg, conn).catch((err) => {
                console.error("[WS] routeMessage error:", err);
                sendError(ws, "Internal server error");
            });
        });

        ws.on("close", () => {
            void handleDisconnect(ws);
        });

        ws.on("error", (err) => {
            console.error("[WS ERROR]:", err);
        });
    });

    return wss;
}

// ===============================
// ROUTER
// ===============================
async function routeMessage(ws: WebSocket, msg: WSMessage, conn: ClientConnection) {
    if (!msg?.type) {
        return sendError(ws, "Missing message type");
    }

    switch (msg.type) {
        case "authenticate":
            await authenticateDevice(ws, msg, conn);
            break;

        case "subscribe":
            subscribeDashboard(ws, msg, conn);
            break;

        case "unsubscribe":
            unsubscribeDashboard(ws, conn);
            break;

        case "data":
            await handleTelemetry(ws, msg, conn);
            break;

        case "widget-update":
            deviceWidgetUpdate(msg, conn);
            break;

        case "schema":
            deviceSchemaUpdate(msg, conn);
            break;

        case "control-update":
            await dashboardControlUpdate(ws, msg, conn);
            break;

        case "stream-control":
            await dashboardStreamControl(ws, msg, conn);
            break;

        case "attendance-log":
            await handleAttendance(ws, msg, conn);
            break;

        default:
            sendError(ws, `Unknown message type: ${msg.type}`);
    }
}

// ===============================
// AUTHENTICATION (DEVICE)
// ===============================
async function authenticateDevice(ws: WebSocket, msg: WSMessage, conn: ClientConnection) {
    const { token, deviceId, deviceToken, localIp } = msg.data || {};
    if (localIp) conn.localIp = localIp;

    try {
        const db = await getDbCached();
        const { ObjectId } = await import("mongodb");

        // ----- JWT AUTH (recommended) -----
        if (token) {
            const parts = token.split(".");
            if (parts.length !== 3) throw new Error("Invalid JWT");

            const payload = JSON.parse(
                Buffer.from(parts[1], "base64url").toString()
            );

            const project = await db
                .collection("projects")
                .findOne({ _id: new ObjectId(payload.projectId) });

            if (!project) throw new Error("Project not found");

            const verified = verifyJWT(token, project.encryptionKey);
            if (!verified) throw new Error("Invalid JWT");

            conn.authenticated = true;
            conn.role = "device";
            conn.deviceId = verified.deviceId;
            conn.projectId = verified.projectId;
            conn.userId = verified.userId ?? project.ownerId?.toString();

            // Track device socket
            if (conn.deviceId) {
                deviceSockets.set(conn.deviceId, ws);
            }

            // Mark online
            await db.collection("devices").updateOne(
                { deviceId: conn.deviceId },
                {
                    $set: {
                        status: "online",
                        ip: conn.clientIp ?? null,
                        localIp: conn.localIp ?? null,
                        lastSeen: new Date(),
                    },
                }
            );

            // Fetch stream preferences + latestData and send to device
            const deviceDoc = await db.collection("devices").findOne(
                { deviceId: conn.deviceId },
                { projection: { streamPreferences: 1, latestData: 1 } }
            );

            const streamPrefs = deviceDoc?.streamPreferences?.virtualPins || {};

            // Preload latestData cache if exists
            if (deviceDoc?.latestData) {
                deviceLatestState.set(conn.deviceId!, deviceDoc.latestData);
            }

            send(ws, "authenticated", {
                deviceId: conn.deviceId,
                ip: conn.clientIp,
                localIp: conn.localIp,
                streamPreferences: streamPrefs,
            });

            // Notify dashboards
            broadcastDeviceStatus(conn.deviceId!, "online", conn);
            console.log(`[WS] Device ${conn.deviceId} authenticated via JWT`);
            return;
        }

        // ----- TOKEN AUTH (fallback) -----
        if (deviceId && deviceToken) {
            const device = await db.collection("devices").findOne({ deviceId });
            if (!device) throw new Error("Device not found");
            if (device.deviceToken !== deviceToken) throw new Error("Invalid token");

            conn.authenticated = true;
            conn.role = "device";
            conn.deviceId = deviceId;
            conn.projectId = device.projectId?.toString();
            conn.userId = device.userId?.toString();

            deviceSockets.set(deviceId, ws);

            await db.collection("devices").updateOne(
                { deviceId },
                {
                    $set: {
                        status: "online",
                        ip: conn.clientIp ?? null,
                        localIp: conn.localIp ?? null,
                        lastSeen: new Date(),
                    },
                }
            );

            const deviceDoc = await db.collection("devices").findOne(
                { deviceId },
                { projection: { streamPreferences: 1, latestData: 1 } }
            );

            const streamPrefs = deviceDoc?.streamPreferences?.virtualPins || {};

            // Preload latestData cache if exists
            if (deviceDoc?.latestData) {
                deviceLatestState.set(deviceId, deviceDoc.latestData);
            }

            send(ws, "authenticated", {
                deviceId,
                ip: conn.clientIp,
                localIp: conn.localIp,
                streamPreferences: streamPrefs,
            });

            broadcastDeviceStatus(deviceId, "online", conn);
            console.log(`[WS] Device ${deviceId} authenticated via token`);
            return;
        }

        throw new Error("Missing token or deviceId + deviceToken");
    } catch (err) {
        console.error("[WS AUTH ERROR]", err);
        sendError(ws, "Authentication failed");
        ws.close();
    }
}

// ===============================
// TELEMETRY (Device → DB + dashboards)
// ===============================
async function handleTelemetry(ws: WebSocket, msg: WSMessage, conn: ClientConnection) {
    if (!conn.authenticated || conn.role !== "device" || !conn.deviceId) return;

    // Basic per-device rate limiting
    const now = Date.now();
    if (now - conn.telemetryWindowStart > TELEMETRY_WINDOW_MS) {
        conn.telemetryWindowStart = now;
        conn.telemetryCountWindow = 0;
    }
    conn.telemetryCountWindow += 1;

    if (conn.telemetryCountWindow > TELEMETRY_MAX_PER_WINDOW) {
        console.warn(
            `[WS] Telemetry rate limit exceeded for device ${conn.deviceId}`
        );
        // We won't close connection, but drop this message
        sendError(ws, "Telemetry rate limit exceeded");
        return;
    }

    const incoming = msg.data || {};
    const ts = new Date();
    const entries: TelemetryEntry[] = [];

    // ---- Build TelemetryEntry only from incoming message (delta) ----
    // Top-level numeric fields
    for (const [key, value] of Object.entries(incoming)) {
        if (key === "virtualPins") continue;
        if (typeof value === "number" && !Number.isNaN(value)) {
            entries.push({
                deviceId: conn.deviceId,
                key,
                value,
                timestamp: ts,
            });
        }
    }

    // Virtual pins
    if (incoming.virtualPins && typeof incoming.virtualPins === "object") {
        Object.entries(incoming.virtualPins).forEach(([pin, rawVal]) => {
            let value: any = rawVal;
            if (typeof rawVal === "string") {
                const parsed = parseFloat(rawVal);
                if (!Number.isNaN(parsed)) value = parsed;
            }
            if (typeof value === "number" && !Number.isNaN(value)) {
                entries.push({
                    deviceId: conn.deviceId!,
                    key: `V${pin}`,
                    value,
                    timestamp: ts,
                });
            }
        });
    }

    // Add to global telemetry buffer (batched insert)
    if (entries.length > 0) {
        telemetryBuffer.push(...entries);
    }

    // ---- MERGE INCOMING DATA INTO FULL LATEST STATE ----
    const prev = deviceLatestState.get(conn.deviceId) || {};
    const prevVP =
        prev.virtualPins && typeof prev.virtualPins === "object"
            ? prev.virtualPins
            : {};

    const incomingVP =
        incoming.virtualPins && typeof incoming.virtualPins === "object"
            ? incoming.virtualPins
            : {};

    // Merge virtualPins: keep old pins unless overwritten
    const mergedVP = {
        ...prevVP,
        ...incomingVP,
    };

    // Merge top-level fields (incoming overrides previous)
    const mergedLatestData = {
        ...prev,
        ...incoming,
        virtualPins: mergedVP,
    };

    deviceLatestState.set(conn.deviceId, mergedLatestData);

    // Update device latestData and lastSeen in DB (non-batched, but small)
    try {
        const db = await getDbCached();
        await db.collection("devices").updateOne(
            { deviceId: conn.deviceId },
            {
                $set: {
                    latestData: mergedLatestData,
                    lastSeen: ts,
                },
            }
        );
    } catch (err) {
        console.error("[WS TELEMETRY LATESTDATA ERROR]", err);
    }

    // 🔥 IMPORTANT:
    // Broadcast ONLY what the device actually sent (delta),
    // so we don't overwrite control pins (e.g., V5) with stale values.
    broadcastToSubscribers(conn.deviceId, {
        type: "data-update",
        data: incoming,
    });
}

// Batched flush to DB
async function flushTelemetryBuffer() {
    if (telemetryBuffer.length === 0) return;
    const batch = telemetryBuffer.splice(0, telemetryBuffer.length);

    try {
        const db = await getDbCached();
        await db.collection("telemetry").insertMany(batch);
    } catch (err) {
        console.error("[WS TELEMETRY FLUSH ERROR]", err);
        // If flush fails, you might consider re-queueing batch, but that
        // can lead to memory issues if DB is persistently failing.
    }
}

// ===============================
// DEVICE → widget-update / schema
// ===============================
function deviceWidgetUpdate(msg: WSMessage, conn: ClientConnection) {
    if (conn.role !== "device" || !conn.deviceId) return;
    broadcastToSubscribers(conn.deviceId, msg);
}

function deviceSchemaUpdate(msg: WSMessage, conn: ClientConnection) {
    if (conn.role !== "device" || !conn.deviceId) return;
    broadcastToSubscribers(conn.deviceId, {
        type: "schema",
        data: msg.data,
    });
}

// ===============================
// DASHBOARD → control-update
// ===============================
async function dashboardControlUpdate(ws: WebSocket, msg: WSMessage, conn: ClientConnection) {
    if (conn.role !== "dashboard" || !msg.data?.deviceId) {
        return sendError(ws, "Unauthorized control-update");
    }

    const { deviceId, pin, virtualPin, value, action } = msg.data;

    const deviceSocket = deviceSockets.get(deviceId);
    if (!deviceSocket || deviceSocket.readyState !== WebSocket.OPEN) {
        return sendError(ws, "Target device not connected");
    }

    // 1) Forward control message to device
    try {
        deviceSocket.send(
            JSON.stringify({
                type: "control",
                data: {
                    pin,
                    virtualPin,
                    value,
                    action,
                },
            })
        );
    } catch (err) {
        console.error("[WS CONTROL FORWARD ERROR]", err);
        sendError(ws, "Failed to forward control message");
        return;
    }

    // 2) Update in-memory latestData with this control state (e.g. V5)
    const prev = deviceLatestState.get(deviceId) || {};
    const prevVP =
        prev.virtualPins && typeof prev.virtualPins === "object"
            ? prev.virtualPins
            : {};

    const mergedVP = {
        ...prevVP,
        ...(typeof virtualPin === "number"
            ? { [virtualPin]: value }
            : {}),
    };

    const mergedLatestData = {
        ...prev,
        virtualPins: mergedVP,
    };

    deviceLatestState.set(deviceId, mergedLatestData);

    // 3) Persist latestData to DB so new dashboards see correct LED state on subscribe
    try {
        const db = await getDbCached();
        await db.collection("devices").updateOne(
            { deviceId },
            {
                $set: {
                    latestData: mergedLatestData,
                    updatedAt: new Date(),
                },
            }
        );
    } catch (err) {
        console.error("[WS CONTROL LATESTDATA ERROR]", err);
    }

    // 4) Broadcast control change to all subscribed dashboards
    broadcastToSubscribers(deviceId, {
        type: "control-update",
        data: {
            deviceId,
            pin,
            virtualPin,
            value,
            action,
        },
    });
}

// ===============================
// DASHBOARD → stream-control
// ===============================
//
// data: { deviceId, virtualPin, enabled }
//
// - Forwards to device so firmware can stop/start sending that pin
// - ALSO persisted in DB under devices.streamPreferences.virtualPins[pin].enabled
//
async function dashboardStreamControl(ws: WebSocket, msg: WSMessage, conn: ClientConnection) {
    if (conn.role !== "dashboard") return sendError(ws, "Unauthorized stream-control");
    const { deviceId, virtualPin, enabled } = msg.data || {};

    if (!deviceId || typeof virtualPin !== "number") {
        return sendError(ws, "deviceId and virtualPin required");
    }

    // 1) Forward to device (real-time)
    const deviceSocket = deviceSockets.get(deviceId);
    if (deviceSocket && deviceSocket.readyState === WebSocket.OPEN) {
        try {
            deviceSocket.send(
                JSON.stringify({
                    type: "stream-control",
                    data: {
                        virtualPin,
                        enabled,
                    },
                })
            );
        } catch (err) {
            console.error("[WS STREAM-CONTROL FORWARD ERROR]", err);
        }
    }

    // 2) Persist in DB
    try {
        const db = await getDbCached();

        await db.collection("devices").updateOne(
            { deviceId },
            {
                $set: {
                    [`streamPreferences.virtualPins.${virtualPin}.enabled`]: enabled,
                    updatedAt: new Date(),
                },
            }
        );

        send(ws, "stream-control-ack", { deviceId, virtualPin, enabled });
    } catch (err) {
        console.error("[WS STREAM-CONTROL ERROR]", err);
        sendError(ws, "Failed to persist stream preference");
    }
}

// ===============================
// DASHBOARD: SUBSCRIBE / UNSUBSCRIBE
// ===============================
function subscribeDashboard(ws: WebSocket, msg: WSMessage, conn: ClientConnection) {
    const { deviceId } = msg.data || {};
    if (!deviceId) return sendError(ws, "deviceId required for subscribe");

    conn.role = "dashboard";
    conn.subscribedDeviceId = deviceId;

    // Register subscription
    let set = deviceSubscribers.get(deviceId);
    if (!set) {
        set = new Set<WebSocket>();
        deviceSubscribers.set(deviceId, set);
    }
    set.add(ws);

    send(ws, "subscribed", { deviceId });

    // Send current latestData immediately on subscribe (snapshot)
    const latest = deviceLatestState.get(deviceId);
    if (latest) {
        send(ws, "data-update", { ...latest });
    }
}

function unsubscribeDashboard(ws: WebSocket, conn: ClientConnection) {
    const deviceId = conn.subscribedDeviceId;
    conn.subscribedDeviceId = undefined;

    if (deviceId) {
        const set = deviceSubscribers.get(deviceId);
        if (set) {
            set.delete(ws);
            if (set.size === 0) deviceSubscribers.delete(deviceId);
        }
    }

    send(ws, "unsubscribed", {});
}

// ===============================
// ATTENDANCE (Device → DB)
// ===============================
async function handleAttendance(ws: WebSocket, msg: WSMessage, conn: ClientConnection) {
    if (conn.role !== "device" || !conn.projectId) {
        return sendError(ws, "Unauthorized attendance-log");
    }

    try {
        const db = await getDbCached();
        const { ObjectId } = await import("mongodb");

        const { rfidTag, pin } = msg.data || {};
        const query: any = { projectId: new ObjectId(conn.projectId) };

        if (rfidTag) query["data.rfidTag"] = rfidTag;
        if (pin) query["data.pin"] = pin;

        const user = await db.collection("project_users").findOne(query);

        if (!user) {
            send(ws, "attendance-ack", { success: false, error: "User not found" });
            return;
        }

        await db.collection("attendance_logs").insertOne({
            userId: user._id,
            deviceId: conn.deviceId,
            projectId: conn.projectId,
            timestamp: new Date(),
            method: rfidTag ? "rfid" : "pin",
        });

        send(ws, "attendance-ack", { success: true });
    } catch (err) {
        console.error("[WS ATTENDANCE ERROR]", err);
        sendError(ws, "Attendance logging failed");
    }
}

// ===============================
// DISCONNECT
// ===============================
async function handleDisconnect(ws: WebSocket) {
    const conn = clients.get(ws);
    if (!conn) return;

    clients.delete(ws);

    // Remove from deviceSockets if this is its device
    if (conn.role === "device" && conn.deviceId) {
        const current = deviceSockets.get(conn.deviceId);
        if (current === ws) {
            deviceSockets.delete(conn.deviceId);
        }

        try {
            const db = await getDbCached();
            await db.collection("devices").updateOne(
                { deviceId: conn.deviceId },
                {
                    $set: {
                        status: "offline",
                        lastSeen: new Date(),
                    },
                }
            );
            broadcastDeviceStatus(conn.deviceId, "offline", conn);
        } catch (err) {
            console.error("[WS DISCONNECT DB ERROR]", err);
        }
    }

    // Remove from dashboard subscribers
    if (conn.role === "dashboard" && conn.subscribedDeviceId) {
        const set = deviceSubscribers.get(conn.subscribedDeviceId);
        if (set) {
            set.delete(ws);
            if (set.size === 0) deviceSubscribers.delete(conn.subscribedDeviceId);
        }
    }
}

// ===============================
// HELPERS
// ===============================
function send(ws: WebSocket, type: string, data: any) {
    if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type, data }));
    }
}

function sendError(ws: WebSocket, errorMsg: string) {
    send(ws, "error", { error: errorMsg });
}

function broadcastToSubscribers(deviceId: string, msg: any) {
    const set = deviceSubscribers.get(deviceId);
    if (!set) return;

    const text = JSON.stringify(msg);
    set.forEach((ws) => {
        if (ws.readyState === WebSocket.OPEN) {
            ws.send(text);
        }
    });
}

function broadcastDeviceStatus(deviceId: string, status: "online" | "offline", conn: ClientConnection) {
    // We might want to broadcast this to dashboards watching this device
    // For now, we just update the DB and let dashboards pull or get notified if they are subscribed
    // If a dashboard is subscribed to a device, it should know if it goes offline
    broadcastToSubscribers(deviceId, {
        type: "status-change",
        data: {
            deviceId,
            status,
            lastSeen: new Date(),
            ip: conn.clientIp,
        },
    });
}
