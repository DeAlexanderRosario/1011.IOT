import "dotenv/config";
import { initializeWebSocketServer } from "./lib/websocket";

const port = parseInt(process.env.PORT || "3002", 10);

console.log("───────────────────────────────────────────");
console.log(" Starting IoT WebSocket Server");
console.log("───────────────────────────────────────────");

initializeWebSocketServer(port);
