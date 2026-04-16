# MiniRaft Architecture Document

## Overview

MiniRaft is a distributed drawing board application that implements a simplified Raft consensus protocol (RAFT-lite) to ensure fault-tolerant, consistent replication of drawing strokes across multiple replica nodes. The system consists of a web-based frontend, a gateway service for client coordination, and three replica nodes that maintain consensus through leader election and log replication.

## 1. Cluster Diagram

```
┌─────────────────┐    ┌─────────────────┐
│   Frontend      │    │    Gateway      │
│   (Nginx:8080)  │◄──►│  (Express:4000) │
│                 │    │                 │
│ - HTML Canvas   │    │ - WebSocket Hub │
│ - Drawing UI    │    │ - Leader Tracker│
│ - Real-time WS  │    │ - Stroke Router │
└─────────────────┘    └─────────────────┘
         │                       │
         │                       │
         ▼                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Replica 1     │    │   Replica 2     │    │   Replica 3     │
│ (Express:3000)  │◄──►│ (Express:3000)  │◄──►│ (Express:3000)  │
│                 │    │                 │    │                 │
│ - Raft Follower │    │ - Raft Follower │    │ - Raft Follower │
│ - Log Storage   │    │ - Log Storage   │    │ - Log Storage   │
│ - Heartbeat     │    │ - Heartbeat     │    │ - Heartbeat     │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         ▲                       ▲                       ▲
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 │
                    ┌─────────────────┐
                    │   Raft Network │
                    │   (Docker Net) │
                    └─────────────────┘
```

### Network Architecture
- **Frontend (Port 8080)**: Static HTML served by Nginx, connects via WebSocket to Gateway
- **Gateway (Port 4000)**: Express.js server handling WebSocket connections and HTTP API routing
- **Replicas (Port 3000 each)**: Three Express.js servers implementing Raft consensus
- **Internal Network**: Docker bridge network (`raftnet`) for inter-service communication

## 2. RAFT-lite Protocol Design

### Core Concepts
MiniRaft implements a simplified version of the Raft consensus algorithm with the following key components:

#### States
- **Follower**: Passive state, responds to leader heartbeats and candidate vote requests
- **Candidate**: Active state during elections, requests votes from peers
- **Leader**: Active state, replicates log entries and sends heartbeats

#### Key Data Structures
```javascript
// Per-replica state
let role = "follower";           // follower | candidate | leader
let currentTerm = 0;             // monotonically increasing term number
let votedFor = null;             // candidate ID voted for in current term
let log = [];                    // array of log entries: {index, term, stroke}
let commitIndex = -1;            // index of highest committed entry
let currentLeader = null;        // current leader replica ID
```

#### Timing Parameters
- **Heartbeat Interval**: 100ms (leader sends periodic heartbeats)
- **Election Timeout**: Random between 400-700ms (follower becomes candidate if no heartbeat)
- **Request Timeout**: 150ms for vote requests, 300ms for replication

### Protocol Flow

#### 1. Normal Operation
```
Leader Election → Log Replication → Commit → Broadcast
     ↓              ↓              ↓         ↓
  Timeout       AppendEntry     Majority   WebSocket
  Trigger       to Followers    Reached    to Clients
```

#### 2. Leader Election Process
1. Follower times out waiting for heartbeat
2. Becomes candidate, increments term
3. Votes for itself, requests votes from peers
4. If majority votes received → becomes leader
5. If election fails → reverts to follower

#### 3. Log Replication Process
1. Client sends stroke to gateway
2. Gateway forwards to current leader
3. Leader appends stroke to its log
4. Leader replicates to followers via AppendEntries RPC
5. When majority acknowledge → commit entry
6. Leader notifies gateway to broadcast to clients

## 3. State Transition Diagrams

### Replica State Machine

```
┌─────────────┐     Election     ┌─────────────┐
│  Follower   │ ──────────────► │  Candidate  │
│             │◄──────────────── │             │
│ • Receive   │   Higher Term/   │ • Request   │
│   Heartbeats│   Leader Found   │   Votes     │
│ • Vote in   │                  │ • Count     │
│   Elections │                  │   Votes     │
└─────────────┘                  └─────────────┘
      ▲                                 │
      │                                 │ Majority
      │                                 ▼
      │                        ┌─────────────┐
      │                        │   Leader    │
      │                        │             │
      │                        │ • Send      │
      │                        │   Heartbeats│
      │                        │ • Replicate │
      │                        │   Log       │
      └────────────────────────┴─────────────┘
               Higher Term Received
```

### Stroke Processing Flow

```
Client Stroke → Gateway → Leader → Followers → Commit → Broadcast
     │             │         │         │         │         │
     ▼             ▼         ▼         ▼         ▼         ▼
  Draw Local   Forward to   Append to  Replicate  Majority  Notify
  Immediately  Current     Own Log    to Peers   ACKs      Gateway
                Leader                           Received  to WS
```

### Failure Recovery States

```
Node Failure → Election Timeout → New Election → Leader Re-election
     │                │                │                │
     ▼                ▼                ▼                ▼
  Partitioned     Follower        Candidate       New Leader
  from Cluster    becomes         requests        takes over
                  Candidate       votes           replication
```

## 4. API Definition

### Gateway API (Port 4000)

#### HTTP Endpoints
- `GET /health` - Gateway status and leader information
  ```json
  {
    "service": "gateway",
    "status": "ok",
    "leader": "http://replica1:3000",
    "connectedClients": 5
  }
  ```

- `POST /leader` - Notify gateway of new leader
  ```json
  {
    "leaderId": "replica2",
    "term": 5
  }
  ```

- `POST /committed` - Notify gateway of committed stroke for broadcast
  ```json
  {
    "stroke": {
      "x1": 100, "y1": 200, "x2": 105, "y2": 205,
      "color": "#2d3436", "width": 3
    }
  }
  ```

- `POST /stroke` - Forward stroke from HTTP clients to leader
  ```json
  {
    "x1": 100, "y1": 200, "x2": 105, "y2": 205,
    "color": "#2d3436", "width": 3
  }
  ```

#### WebSocket Protocol
- **Connection**: `ws://gateway:4000`
- **Client Messages**:
  - Stroke: `{"type": "stroke", "stroke": {...}}`
  - Clear: `{"type": "clear"}`

- **Server Messages**:
  - Welcome: `{"type": "welcome", "message": "connected to gateway"}`
  - Stroke: `{"type": "stroke", "stroke": {...}}`
  - Clear: `{"type": "clear"}`

### Replica API (Port 3000)

#### HTTP Endpoints
- `GET /health` - Replica status and Raft state
  ```json
  {
    "id": "replica1",
    "role": "leader",
    "term": 3,
    "leader": "replica1",
    "logLength": 42,
    "commitIndex": 41,
    "peers": ["http://replica2:3000", "http://replica3:3000"]
  }
  ```

- `POST /request-vote` - Vote request from candidate
  ```json
  {
    "term": 4,
    "candidateId": "replica2",
    "lastLogIndex": 41,
    "lastLogTerm": 3
  }
  ```
  Response:
  ```json
  {
    "voteGranted": true,
    "term": 4
  }
  ```

- `POST /heartbeat` - Heartbeat from leader
  ```json
  {
    "term": 3,
    "leaderId": "replica1"
  }
  ```
  Response:
  ```json
  {
    "success": true,
    "term": 3
  }
  ```

- `POST /append-entries` - Log replication from leader
  ```json
  {
    "term": 3,
    "leaderId": "replica1",
    "entry": {
      "index": 42,
      "term": 3,
      "stroke": {...}
    },
    "prevLogIndex": 41,
    "prevLogTerm": 3,
    "leaderCommit": 41
  }
  ```
  Response:
  ```json
  {
    "success": true,
    "term": 3
  }
  ```

- `POST /stroke` - Stroke submission (leader only)
  ```json
  {
    "x1": 100, "y1": 200, "x2": 105, "y2": 205,
    "color": "#2d3436", "width": 3
  }
  ```
  Response:
  ```json
  {
    "success": true,
    "committed": true,
    "index": 42
  }
  ```

- `GET /sync-log?from=10` - Log synchronization for rejoining nodes
  ```json
  {
    "entries": [...],
    "commitIndex": 41
  }
  ```

## 5. Failure-Handling Design

### Failure Types and Mitigation

#### 1. Network Partitioning
- **Detection**: Heartbeat timeouts trigger elections
- **Recovery**: Surviving majority elects new leader
- **Data Consistency**: Partitioned nodes cannot commit new entries

#### 2. Node Crashes
- **Detection**: Failed heartbeats from leader trigger election
- **Recovery**: Remaining nodes elect new leader, continue operation
- **Rejoining**: Crashed node syncs log from current leader

#### 3. Leader Failure
- **Detection**: Followers detect missing heartbeats
- **Recovery**: Election timeout triggers new election
- **Guarantee**: At most one leader per term

#### 4. Message Loss
- **Detection**: Replication timeouts trigger retries
- **Recovery**: Leaders retry failed replications
- **Guarantee**: Entries committed to majority are durable

### Fault Tolerance Metrics
- **Availability**: System remains operational with ≥2 nodes
- **Consistency**: Linearizable operations via Raft consensus
- **Partition Tolerance**: Survives network partitions
- **Durability**: Committed entries survive single node failures

### Recovery Protocols

#### Leader Failure Recovery
```
1. Leader crashes
2. Followers detect timeout (400-700ms)
3. Followers become candidates
4. Election occurs in new term
5. New leader elected
6. New leader sends heartbeats
7. Normal operation resumes
```

#### Network Partition Recovery
```
1. Network splits cluster
2. Each partition elects leader
3. When partition heals:
   - Higher term leader wins
   - Lower term leader steps down
   - Log conflicts resolved
   - Single leader emerges
```

#### Node Rejoin Protocol
```
1. Failed node restarts
2. Connects to cluster
3. Receives heartbeats from leader
4. Syncs missing log entries
5. Participates in consensus
```

### Safety Guarantees
- **Election Safety**: At most one leader per term
- **Leader Append-Only**: Leaders never overwrite log entries
- **Log Matching**: If logs contain entry with same index/term, logs identical
- **Leader Completeness**: Committed entries present in future leaders
- **State Machine Safety**: Replicated state machine executes same commands

This design ensures the distributed drawing board remains consistent and available despite various failure scenarios, providing a reliable collaborative drawing experience.