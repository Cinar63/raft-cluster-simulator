# Raft Cluster Simulator

Interactive visualization of the **Raft Consensus Algorithm** with real-time D3.js cluster simulation.

## Features

- **Full Raft Implementation**: Leader election, log replication, snapshotting, membership changes
- **Cluster Simulator**: 5-node cluster with configurable network conditions
- **Network Simulation**: Partitions, packet loss (5%), latency (10-100ms)
- **Real-time Visualization**: Force-directed graph with animated message passing
- **Interactive Controls**: Propose commands, create/heal partitions, view metrics

## Quick Start

```bash
# Clone the repository
git clone https://github.com/Cinar63/raft-cluster-simulator.git
cd raft-cluster-simulator

# Install dependencies
npm install

# Start development server
npm run dev
```

Open http://localhost:5173 in your browser.

## Build for Production

```bash
npm run build
# Output in dist/ folder
```

## Usage

| Control | Action |
|---------|--------|
| **Node Count** | Number of voting nodes (3-7) |
| **Learner Count** | Non-voting nodes that replicate log |
| **Propose Command** | Submit a command to the cluster (replicates via Raft) |
| **Create Partition** | Split cluster into two partitions (simulates network failure) |
| **Heal All** | Restore network connectivity |
| **Log Tab** | View committed log entries in real-time |
| **Metrics Tab** | Cluster overview, per-node stats, network message log |

## Visual Guide

- 🟢 **Green node** = Leader (handles all writes)
- 🟠 **Orange node** = Candidate (running for election)
- ⚪ **Gray node** = Follower (replicates from leader)
- 🟢 **Green arrows** = Delivered messages
- 🔴 **Red arrows** = Dropped messages (packet loss / partition)
- 🔴 **Red dashed box** = Network partition

## Architecture

```
src/
├── types.ts      # TypeScript interfaces (LogEntry, NodeState, RaftMessage, etc.)
├── raft.ts       # RaftNode + ClusterSimulator (~900 lines)
├── simulator.ts  # D3.js visualization (~500 lines)
└── main.ts       # UI event handlers + simulator initialization
```

## Tech Stack

- **TypeScript** (strict mode)
- **Vite** (dev server + build)
- **D3.js v7** (force-directed graph, transitions)
- **nanoid** (unique IDs)
- **Vitest** (testing)

## Raft Implementation Details

- **Leader Election**: Randomized timeouts (1500-3000ms), RequestVote RPC
- **Log Replication**: AppendEntries RPC, matchIndex/nextIndex tracking
- **Snapshotting**: Automatic after 1000 entries, InstallSnapshot RPC
- **Membership Changes**: Joint consensus (not yet exposed in UI)
- **Learner Nodes**: Non-voting followers for read scaling
- **Pipeline Replication**: Parallel AppendEntries for throughput

## License

MIT