const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const axios = require("axios");

const app = express();
app.use(express.json());
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const REPLICAS = [
  process.env.REPLICA1_URL || "http://replica1:3000",
  process.env.REPLICA2_URL || "http://replica2:3000",
  process.env.REPLICA3_URL || "http://replica3:3000",
];

// --- State ---
let currentLeaderUrl = null;
let clients = new Set();

function log_msg(msg) {
  console.log(`[gateway] ${msg}`);
}

// --- broadcast helper ---
function broadcast(msg) {
  const data = JSON.stringify(msg);
  for (const c of clients) {
    if (c.readyState === WebSocket.OPEN) {
      c.send(data);
    }
  }
}

// --- Find leader by polling replicas ---
async function findLeader() {
  for (const url of REPLICAS) {
    try {
      const { data } = await axios.get(`${url}/health`, { timeout: 200 });

      if (data.role === "leader") {
        if (currentLeaderUrl !== url) {
          log_msg(`new leader detected: ${url} at term ${data.term}`);
          currentLeaderUrl = url;

          broadcast({
            type: "leader",
            leaderId: url.replace("http://", "")
          });
        }
        return url;
      }
    } catch (err) {}
  }

  currentLeaderUrl = null;

  broadcast({
    type: "leader",
    leaderId: "none"
  });

  return null;
}

// Poll for leader every 500ms
setInterval(findLeader, 500);

// --- Routes ---

app.get("/health", (req, res) => {
  res.json({
    service: "gateway",
    status: "ok",
    leader: currentLeaderUrl,
    connectedClients: clients.size,
  });
});

// Called by replica when it becomes leader
app.post("/leader", (req, res) => {
  const { leaderId, term } = req.body;
  const leaderUrl = REPLICAS.find((url) => url.includes(leaderId));

  if (leaderUrl) {
    currentLeaderUrl = leaderUrl;
    log_msg(`leader updated to ${leaderUrl} (term ${term})`);

    broadcast({
      type: "leader",
      leaderId: leaderUrl.replace("http://", "")
    });
  }

  res.json({ success: true });
});

// Called by leader after a stroke is committed
app.post("/committed", (req, res) => {
  const { stroke } = req.body;

  log_msg(`broadcasting committed stroke to ${clients.size} clients`);

  broadcast({
    type: "stroke",
    stroke
  });

  res.json({ success: true });
});

// Forward stroke from browser to leader (HTTP path)
app.post("/stroke", async (req, res) => {
  const leader = currentLeaderUrl || await findLeader();

  if (!leader) {
    return res.status(503).json({ error: "no leader available" });
  }

  try {
    const { data } = await axios.post(
      `${leader}/stroke`,
      req.body,
      { timeout: 1000 }
    );

    res.json(data);
  } catch (err) {
    log_msg(`stroke forward failed — ${err.message}`);
    currentLeaderUrl = null;
    await findLeader();
    res.status(503).json({ error: "stroke failed, try again" });
  }
});

// --- WebSocket ---
wss.on("connection", (ws) => {
  clients.add(ws);

  log_msg(`client connected (total: ${clients.size})`);

  ws.send(JSON.stringify({
    type: "welcome",
    message: "connected to gateway"
  }));

  // send leader immediately
  ws.send(JSON.stringify({
    type: "leader",
    leaderId: currentLeaderUrl
      ? currentLeaderUrl.replace("http://", "")
      : "unknown"
  }));

  // send client count
  broadcast({
    type: "clients",
    count: clients.size
  });

  ws.on("message", async (msg) => {
    try {
      const data = JSON.parse(msg);

      if (data.type === "stroke") {
        let success = false;
        let attempts = 0;

        while (!success && attempts < 5) {
          attempts++;
          const leader = currentLeaderUrl || await findLeader();

          if (!leader) {
            log_msg(`no leader found, attempt ${attempts}, waiting...`);
            await new Promise(r => setTimeout(r, 300));
            continue;
          }

          try {
            await axios.post(
              `${leader}/stroke`,
              data.stroke,
              { timeout: 1000 }
            );
            success = true;
          } catch (err) {
            log_msg(
              `stroke attempt ${attempts} failed to ${leader} — ${err.message}`
            );
            currentLeaderUrl = null;
            await new Promise(r => setTimeout(r, 300));
          }
        }

        if (!success) {
          ws.send(JSON.stringify({
            type: "error",
            message: "stroke failed after retries"
          }));
        }
      }

      if (data.type === "clear") {
        log_msg("broadcasting clear to all clients");

        broadcast({
          type: "clear"
        });
      }

    } catch (err) {
      log_msg(`ws message error — ${err.message}`);
    }
  });

  ws.on("close", () => {
    clients.delete(ws);

    log_msg(`client disconnected (total: ${clients.size})`);

    broadcast({
      type: "clients",
      count: clients.size
    });
  });
});

const PORT = 4000;

server.listen(PORT, () => {
  log_msg(`running on port ${PORT}`);
  setTimeout(findLeader, 1000);
});