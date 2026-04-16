const express = require("express");
const axios = require("axios");
const app = express();
app.use(express.json());

const REPLICA_ID = process.env.REPLICA_ID || "replica1";
const PORT = process.env.PORT || 3000;
const PEERS = process.env.PEERS ? process.env.PEERS.split(",") : [];
const GATEWAY_URL = process.env.GATEWAY_URL || "http://gateway:4000";

// --- State ---
let role = "follower";
let currentTerm = 0;
let votedFor = null;
let log = [];
let commitIndex = -1;
let electionTimer = null;
let heartbeatTimer = null;
let currentLeader = null;

const HEARTBEAT_INTERVAL = 100;
const ELECTION_TIMEOUT_MIN = 400;
const ELECTION_TIMEOUT_MAX = 700;

function log_msg(msg) {
  console.log(`[${REPLICA_ID}][term:${currentTerm}][${role}] ${msg}`);
}

// --- Election Timer ---
function resetElectionTimer() {
  if (electionTimer) clearTimeout(electionTimer);
  const timeout =
    Math.floor(Math.random() * (ELECTION_TIMEOUT_MAX - ELECTION_TIMEOUT_MIN)) +
    ELECTION_TIMEOUT_MIN;
  electionTimer = setTimeout(() => {
    if (role !== "leader") {
      log_msg("election timeout — starting election");
      startElection();
    }
  }, timeout);
}

// --- Step Down ---
function stepDown(term) {
  currentTerm = term;
  role = "follower";
  votedFor = null;
  currentLeader = null;
  if (heartbeatTimer) clearInterval(heartbeatTimer);
  heartbeatTimer = null;
  if (electionTimer) clearTimeout(electionTimer);
  resetElectionTimer();
}

// --- Start Election ---
async function startElection() {
  if (role === "leader") return;

  role = "candidate";
  currentTerm += 1;
  votedFor = REPLICA_ID;
  let votes = 1;
  const termForThisElection = currentTerm;

  log_msg(`starting election for term ${currentTerm}`);
  resetElectionTimer();

  const votePromises = PEERS.map(async (peer) => {
    try {
      const { data } = await axios.post(
        `${peer}/request-vote`,
        {
          term: termForThisElection,
          candidateId: REPLICA_ID,
          lastLogIndex: log.length - 1,
          lastLogTerm: log.length > 0 ? log[log.length - 1].term : 0,
        },
        { timeout: 150 }
      );
      if (data.voteGranted) {
        log_msg(`got vote from ${peer}`);
        votes += 1;
      } else if (data.term > currentTerm) {
        log_msg(`stepping down, peer has higher term ${data.term}`);
        stepDown(data.term);
      }
    } catch (err) {
      log_msg(`no vote response from ${peer} — ${err.message}`);
    }
  });

  await Promise.all(votePromises);

  if (role === "candidate" && currentTerm === termForThisElection) {
    if (votes >= 2) {
      becomeLeader();
    } else {
      log_msg(`election failed with ${votes} vote(s), reverting to follower`);
      role = "follower";
      votedFor = null;
      resetElectionTimer();
    }
  }
}

// --- Become Leader ---
function becomeLeader() {
  role = "leader";
  currentLeader = REPLICA_ID;
  if (electionTimer) clearTimeout(electionTimer);
  log_msg(`★ became LEADER`);
  // Notify gateway of new leader
  axios.post(`${GATEWAY_URL}/leader`, { leaderId: REPLICA_ID, term: currentTerm })
    .catch(() => log_msg("could not notify gateway of leadership"));
  sendHeartbeats();
  heartbeatTimer = setInterval(sendHeartbeats, HEARTBEAT_INTERVAL);
}

// --- Send Heartbeats ---
async function sendHeartbeats() {
  if (role !== "leader") return;
  for (const peer of PEERS) {
    try {
      const { data } = await axios.post(
        `${peer}/heartbeat`,
        { term: currentTerm, leaderId: REPLICA_ID },
        { timeout: 100 }
      );
      if (data.term > currentTerm) {
        log_msg(`stepping down, peer ${peer} has higher term ${data.term}`);
        stepDown(data.term);
        return;
      }
    } catch (err) {
      log_msg(`heartbeat failed to ${peer} — ${err.message}`);
    }
  }
}

// --- Replicate Stroke to Followers ---
async function replicateStroke(entry) {
  let acks = 1; // leader counts as 1
  const replicatePromises = PEERS.map(async (peer) => {
    try {
      const { data } = await axios.post(
        `${peer}/append-entries`,
        {
          term: currentTerm,
          leaderId: REPLICA_ID,
          entry,
          prevLogIndex: log.length - 2,
          prevLogTerm: log.length >= 2 ? log[log.length - 2].term : 0,
          leaderCommit: commitIndex,
        },
        { timeout: 300 }
      );
      if (data.success) {
        log_msg(`replication ACK from ${peer}`);
        acks += 1;
      }
    } catch (err) {
      log_msg(`replication failed to ${peer} — ${err.message}`);
    }
  });

  await Promise.all(replicatePromises);
  return acks;
}

// --- Routes ---

app.get("/health", (req, res) => {
  res.json({
    id: REPLICA_ID,
    role,
    term: currentTerm,
    leader: currentLeader,
    logLength: log.length,
    commitIndex,
    peers: PEERS,
  });
});

app.post("/request-vote", (req, res) => {
  const { term, candidateId } = req.body;

  if (term < currentTerm) {
    return res.json({ voteGranted: false, term: currentTerm });
  }
  if (term > currentTerm) {
    stepDown(term);
  }
  if (votedFor === null || votedFor === candidateId) {
    votedFor = candidateId;
    currentLeader = candidateId;
    if (electionTimer) clearTimeout(electionTimer);
    resetElectionTimer();
    log_msg(`✓ voted for ${candidateId} in term ${term}`);
    return res.json({ voteGranted: true, term: currentTerm });
  }

  log_msg(`✗ rejected vote for ${candidateId}, already voted for ${votedFor}`);
  return res.json({ voteGranted: false, term: currentTerm });
});

app.post("/heartbeat", (req, res) => {
  const { term, leaderId } = req.body;

  if (term < currentTerm) {
    return res.json({ success: false, term: currentTerm });
  }
  if (term >= currentTerm) {
    if (role === "candidate" || (role === "leader" && leaderId !== REPLICA_ID)) {
      log_msg(`stepping down for leader ${leaderId} at term ${term}`);
    }
    currentTerm = term;
    role = "follower";
    votedFor = null;
    currentLeader = leaderId;
    if (heartbeatTimer) { clearInterval(heartbeatTimer); heartbeatTimer = null; }
    if (electionTimer) clearTimeout(electionTimer);
    resetElectionTimer();
  }
  return res.json({ success: true, term: currentTerm });
});

// --- Append Entries (called by leader on followers) ---
app.post("/append-entries", (req, res) => {
  const { term, leaderId, entry, leaderCommit } = req.body;

  if (term < currentTerm) {
    return res.json({ success: false, term: currentTerm });
  }

  // Valid leader — reset election timer
  currentTerm = term;
  role = "follower";
  currentLeader = leaderId;
  if (electionTimer) clearTimeout(electionTimer);
  resetElectionTimer();

  // Append entry to log
  if (entry) {
    log.push(entry);
    log_msg(`appended entry index=${log.length - 1} stroke from leader`);
  }

  // Update commit index if leader is ahead
  if (leaderCommit > commitIndex) {
    commitIndex = Math.min(leaderCommit, log.length - 1);
    log_msg(`commit index updated to ${commitIndex}`);
  }

  return res.json({ success: true, term: currentTerm });
});

// --- Stroke from Gateway (only leader handles this) ---
app.post("/stroke", async (req, res) => {
  if (role !== "leader") {
    return res.status(403).json({ error: "not the leader", leader: currentLeader });
  }

  const stroke = req.body;
  const entry = {
    index: log.length,
    term: currentTerm,
    stroke,
  };

  // Append to leader's own log first
  log.push(entry);
  log_msg(`received stroke, appended at index ${entry.index}`);

  // Replicate to followers
  const acks = await replicateStroke(entry);

  if (acks >= 2) {
    // Majority confirmed — commit
    commitIndex = entry.index;
    log_msg(`stroke committed at index ${commitIndex} with ${acks} acks`);

    // Notify gateway to broadcast to all clients
    try {
      await axios.post(`${GATEWAY_URL}/committed`, { stroke }, { timeout: 300 });
    } catch (err) {
      log_msg(`failed to notify gateway of commit — ${err.message}`);
    }

    return res.json({ success: true, committed: true, index: commitIndex });
  } else {
    // Not enough acks — remove from log
    log.pop();
    log_msg(`stroke rejected — not enough acks (got ${acks})`);
    return res.status(500).json({ error: "could not commit, not enough replicas" });
  }
});

// --- Sync Log (for rejoining nodes) ---
app.get("/sync-log", (req, res) => {
  const from = parseInt(req.query.from) || 0;
  log_msg(`sync-log requested from index ${from}`);
  res.json({ entries: log.slice(from), commitIndex });
});

// --- Start ---
app.listen(PORT, () => {
  log_msg(`started on port ${PORT}, peers: ${PEERS.join(", ")}`);
  setTimeout(resetElectionTimer, Math.random() * 200);
});

//hi this is a test