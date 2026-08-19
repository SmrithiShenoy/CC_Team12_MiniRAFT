# MiniRaft 

A distributed, real-time collaborative whiteboard backed by a self-implemented **simplified Raft consensus protocol (RAFT-lite)**. Every stroke drawn on the canvas is replicated across 3 replica nodes with leader election, log replication, and majority-quorum commits — so the board stays consistent even if a node crashes or the network partitions.

## Why

Most "collaborative drawing app" projects just broadcast strokes over a single WebSocket server. MiniRaft instead treats each stroke as a **log entry** that must be committed via consensus before it's broadcast to clients, so the system tolerates node failure without losing or duplicating strokes.

## Architecture

```
┌─────────────────┐    ┌─────────────────┐
│   Frontend      │    │    Gateway      │
│   (Nginx:8080)  │◄──►│  (Express:4000) │
│ - HTML Canvas   │    │ - WebSocket Hub │
│ - Real-time WS  │    │ - Leader Tracker│
└─────────────────┘    └─────────────────┘
                                 │
         ┌───────────────────────┼───────────────────────┐
         ▼                       ▼                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Replica 1     │◄──►│   Replica 2     │◄──►│   Replica 3     │
│ (Express:3000)  │    │ (Express:3000)  │    │ (Express:3000)  │
│ Raft node       │    │ Raft node       │    │ Raft node       │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

- **Frontend** — static HTML canvas served by Nginx, connects to the gateway over WebSocket
- **Gateway** — Express.js service that tracks the current Raft leader, routes incoming strokes to it, and broadcasts committed strokes to all connected clients
- **Replicas** — 3 Express.js nodes implementing Raft: leader election, heartbeats, log replication, and commit tracking
- **Network** — all services run on an isolated Docker bridge network (`raftnet`)

## How consensus works here

1. A client draws a stroke → sent to the **gateway**
2. Gateway forwards it to the current **Raft leader**
3. Leader appends it to its log and replicates to followers via `AppendEntries`
4. Once a **majority** of replicas acknowledge, the entry is committed
5. Leader notifies the gateway → gateway broadcasts the stroke to all clients

If the leader fails, followers detect missing heartbeats (timeout: 400–700ms, randomized to avoid split votes), a new election is triggered, and a new leader takes over — no stroke is lost as long as a majority of nodes survive.

## Getting started

```bash
git clone https://github.com/SmrithiShenoy/CC_Team12_MiniRAFT.git
cd CC_Team12_MiniRAFT
docker-compose up --build
```

Then open the frontend at [http://localhost:8080](http://localhost:8080).

## Try breaking it

Part of the point of this project is watching it recover:

```bash
# kill the current leader and watch the cluster re-elect
docker stop <leader-container-name>

# check replica health / current role
curl http://localhost:3000/health
```

## Tech stack

Node.js · Express.js · WebSocket · Docker & Docker Compose · Nginx

## Project structure

```
.
├── frontend/     # Nginx-served HTML canvas + WebSocket client
├── gateway/      # WebSocket hub, leader tracking, stroke routing
├── replica/      # Raft node implementation (election, log, heartbeats)
├── ARCHITECTURE.md
└── docker-compose.yml
```
