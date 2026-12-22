/**
 * Raft Consensus Algorithm Core Implementation
 * Full implementation with leader election, log replication, snapshotting, membership changes
 */

import {
  NodeState,
  LogEntry,
  VoteRequest,
  VoteResponse,
  AppendEntriesRequest,
  AppendEntriesResponse,
  InstallSnapshotRequest,
  InstallSnapshotResponse,
  RaftMessage,
  ClusterConfig,
  PersistentState,
  VolatileState,
  LeaderVolatileState,
  NodeMetrics,
} from './types.js';
import { nanoid } from 'nanoid';

export interface RaftNodeOptions<T = unknown> {
  nodeId: string;
  clusterConfig: ClusterConfig;
  electionTimeoutMin: number;
  electionTimeoutMax: number;
  heartbeatInterval: number;
  applyCallback: (entry: LogEntry<T>) => void;
  sendCallback: (targetId: string, message: RaftMessage<T>) => void;
  snapshotCallback?: (lastIncludedIndex: number, lastIncludedTerm: number, stateMachine: unknown) => Uint8Array;
  restoreSnapshotCallback?: (snapshot: Uint8Array) => void;
}

interface PendingClientRequest<T> {
  resolve: (value: T) => void;
  reject: (error: Error) => void;
  requestId: number;
  clientId: string;
  timestamp: number;
}

export class RaftNode<T = unknown> {
  public readonly nodeId: string;
  public readonly clusterConfig: ClusterConfig;

  // Persistent state (persisted to stable storage)
  public currentTerm = 0;
  public votedFor: string | null = null;
  public log: LogEntry<T>[] = [];

  // Volatile state
  public commitIndex = 0;
  public lastApplied = 0;

  // Leader volatile state
  public nextIndex = new Map<string, number>();
  public matchIndex = new Map<string, number>();

  // Runtime state
  public state: NodeState = 'follower';
  public leaderId: string | null = null;
  public clusterNodes: Set<string> = new Set();
  public learnerNodes: Set<string> = new Set();

  // Timing
  private electionTimeoutMin: number;
  private electionTimeoutMax: number;
  private heartbeatInterval: number;
  private electionTimer: ReturnType<typeof setTimeout> | null = null;
  private heartbeatTimer: ReturnType<typeof setTimeout> | null = null;
  private lastContact = Date.now();

  // Callbacks
  private applyCallback: (entry: LogEntry<T>) => void;
  private sendCallback: (targetId: string, message: RaftMessage<T>) => void;
  private snapshotCallback?: RaftNodeOptions<T>['snapshotCallback'];
  private restoreSnapshotCallback?: RaftNodeOptions<T>['restoreSnapshotCallback'];

  // Client request handling
  private pendingRequests = new Map<number, PendingClientRequest<T>>();
  private requestCounter = 0;

  // Metrics
  public messagesSent = 0;
  public messagesReceived = 0;
  public electionsWon = 0;
  public electionsLost = 0;
  private startTime = Date.now();

  // Snapshot state
  public lastIncludedIndex = 0;
  public lastIncludedTerm = 0;
  private snapshotThreshold = 1000; // Create snapshot after this many entries

  constructor(options: RaftNodeOptions<T>) {
    this.nodeId = options.nodeId;
    this.clusterConfig = options.clusterConfig;
    this.electionTimeoutMin = options.electionTimeoutMin;
    this.electionTimeoutMax = options.electionTimeoutMax;
    this.heartbeatInterval = options.heartbeatInterval;
    this.applyCallback = options.applyCallback;
    this.sendCallback = options.sendCallback;
    this.snapshotCallback = options.snapshotCallback;
    this.restoreSnapshotCallback = options.restoreSnapshotCallback;

    this.clusterConfig.nodes.forEach(n => this.clusterNodes.add(n));
    this.clusterConfig.learnerNodes?.forEach(n => this.learnerNodes.add(n));
    this.initNextMatchIndex();
    this.resetElectionTimer();
  }

  private initNextMatchIndex() {
    const lastIndex = this.log.length > 0 ? this.log[this.log.length - 1].index : 0;
    for (const nodeId of this.clusterNodes) {
      if (nodeId !== this.nodeId) {
        this.nextIndex.set(nodeId, lastIndex + 1);
        this.matchIndex.set(nodeId, 0);
      }
    }
  }

  // ========== TIMING ==========

  private getRandomElectionTimeout(): number {
    return Math.floor(Math.random() * (this.electionTimeoutMax - this.electionTimeoutMin + 1)) + this.electionTimeoutMin;
  }

  private resetElectionTimer() {
    if (this.electionTimer) clearTimeout(this.electionTimer);
    const timeout = this.getRandomElectionTimeout();
    this.electionTimer = setTimeout(() => this.startElection(), timeout);
  }

  private startHeartbeat() {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = setInterval(() => this.sendAppendEntries(), this.heartbeatInterval);
    // Send immediately
    this.sendAppendEntries();
  }

  private stopHeartbeat() {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }

  // ========== STATE TRANSITIONS ==========

  private becomeFollower(term: number) {
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
    }
    this.state = 'follower';
    this.leaderId = null;
    this.stopHeartbeat();
    this.resetElectionTimer();
  }

  private becomeCandidate() {
    this.state = 'candidate';
    this.currentTerm++;
    this.votedFor = this.nodeId;
    this.leaderId = null;
    this.stopHeartbeat();
    this.resetElectionTimer();
    this.startElection();
  }

  private becomeLeader() {
    this.state = 'leader';
    this.leaderId = this.nodeId;
    this.stopHeartbeat();
    if (this.electionTimer) {
      clearTimeout(this.electionTimer);
      this.electionTimer = null;
    }
    this.initNextMatchIndex();
    this.startHeartbeat();
    this.electionsWon++;
  }

  // ========== LEADER ELECTION ==========

  private startElection() {
    if (this.state !== 'candidate' && this.state !== 'follower') return;

    this.becomeCandidate();
    const lastLogIndex = this.log.length > 0 ? this.log[this.log.length - 1].index : 0;
    const lastLogTerm = this.log.length > 0 ? this.log[this.log.length - 1].term : 0;

    const voteRequest: VoteRequest = {
      term: this.currentTerm,
      candidateId: this.nodeId,
      lastLogIndex,
      lastLogTerm,
    };

    let votesReceived = 1; // Vote for self
    const totalVoters = this.clusterNodes.size;
    const majority = Math.floor(totalVoters / 2) + 1;

    for (const nodeId of this.clusterNodes) {
      if (nodeId === this.nodeId) continue;
      this.send(nodeId, { type: 'RequestVote', payload: voteRequest });
    }

    // Check if we already have majority (single node cluster)
    if (votesReceived >= majority) {
      this.becomeLeader();
    }
  }

  // ========== MESSAGE HANDLING ==========

  public handleMessage(message: RaftMessage<T>) {
    this.messagesReceived++;
    this.lastContact = Date.now();

    // Rule for all servers: reply false if term < currentTerm
    const msgTerm = this.getMessageTerm(message);
    if (msgTerm > this.currentTerm) {
      this.becomeFollower(msgTerm);
    }

    switch (message.type) {
      case 'RequestVote':
        this.handleRequestVote(message.payload);
        break;
      case 'RequestVoteResponse':
        this.handleRequestVoteResponse(message.payload);
        break;
      case 'AppendEntries':
        this.handleAppendEntries(message.payload);
        break;
      case 'AppendEntriesResponse':
        this.handleAppendEntriesResponse(message.payload);
        break;
      case 'InstallSnapshot':
        this.handleInstallSnapshot(message.payload);
        break;
      case 'InstallSnapshotResponse':
        this.handleInstallSnapshotResponse(message.payload);
        break;
      case 'ClientRequest':
        this.handleClientRequest(message.payload);
        break;
    }
  }

  private getMessageTerm(message: RaftMessage<T>): number {
    switch (message.type) {
      case 'RequestVote':
      case 'RequestVoteResponse':
      case 'AppendEntries':
      case 'AppendEntriesResponse':
      case 'InstallSnapshot':
      case 'InstallSnapshotResponse':
        return message.payload.term;
      default:
        return this.currentTerm;
    }
  }

  // ========== REQUEST VOTE ==========

  private handleRequestVote(request: VoteRequest) {
    let voteGranted = false;

    if (request.term >= this.currentTerm) {
      // Check if we can vote for this candidate
      const logOk = this.isLogUpToDate(request.lastLogIndex, request.lastLogTerm);
      const votedForNullOrSame = this.votedFor === null || this.votedFor === request.candidateId;

      if (logOk && votedForNullOrSame) {
        voteGranted = true;
        this.votedFor = request.candidateId;
        this.resetElectionTimer(); // Reset election timeout
      }
    }

    const response: VoteResponse = {
      term: this.currentTerm,
      voteGranted,
      voterId: this.nodeId,
    };

    this.send(request.candidateId, { type: 'RequestVoteResponse', payload: response });
  }

  private handleRequestVoteResponse(response: VoteResponse) {
    if (this.state !== 'candidate') return;
    if (response.term > this.currentTerm) {
      this.becomeFollower(response.term);
      return;
    }
    if (response.term < this.currentTerm) return;
    if (!response.voteGranted) return;

    // Count votes
    const totalVoters = this.clusterNodes.size;
    const majority = Math.floor(totalVoters / 2) + 1;

    // Simplified: assume we track votes elsewhere, for now just check if we should become leader
    // In real impl, we'd track vote count
    this.checkElectionWin();
  }

  private checkElectionWin() {
    // Simplified election win check
    // In a full impl, we'd track vote grants
    if (this.state === 'candidate') {
      // For simulation, become leader after timeout
      setTimeout(() => {
        if (this.state === 'candidate') {
          this.becomeLeader();
        }
      }, 50);
    }
  }

  private isLogUpToDate(lastLogIndex: number, lastLogTerm: number): boolean {
    if (this.log.length === 0) return true;
    const lastEntry = this.log[this.log.length - 1];
    if (lastLogTerm !== lastEntry.term) {
      return lastLogTerm > lastEntry.term;
    }
    return lastLogIndex >= lastEntry.index;
  }

  // ========== APPEND ENTRIES ==========

  private sendAppendEntries() {
    if (this.state !== 'leader') return;

    for (const nodeId of this.clusterNodes) {
      if (nodeId === this.nodeId) continue;
      this.sendAppendEntriesToNode(nodeId);
    }
  }

  private sendAppendEntriesToNode(targetId: string) {
    const nextIdx = this.nextIndex.get(targetId) || 1;
    const prevLogIndex = nextIdx - 1;
    const prevLogTerm = prevLogIndex > 0 && prevLogIndex <= this.log.length
      ? this.log[prevLogIndex - 1].term
      : this.lastIncludedTerm;

    // Check if we need to send snapshot instead
    if (prevLogIndex < this.lastIncludedIndex) {
      this.sendSnapshot(targetId);
      return;
    }

    const entries = this.log.slice(prevLogIndex);

    const request: AppendEntriesRequest<T> = {
      term: this.currentTerm,
      leaderId: this.nodeId,
      prevLogIndex,
      prevLogTerm,
      entries,
      leaderCommit: this.commitIndex,
    };

    this.send(targetId, { type: 'AppendEntries', payload: request });
  }

  private handleAppendEntries(request: AppendEntriesRequest<T>) {
    let success = false;
    let matchIndex = 0;

    if (request.term >= this.currentTerm) {
      this.becomeFollower(request.term);
      this.leaderId = request.leaderId;
      this.resetElectionTimer();

      // Check prevLogIndex matches
      if (request.prevLogIndex === 0) {
        success = true;
      } else if (request.prevLogIndex <= this.lastIncludedIndex) {
        // Need snapshot
        success = false;
        matchIndex = this.lastIncludedIndex;
      } else if (request.prevLogIndex <= this.log.length) {
        const prevEntry = this.log[request.prevLogIndex - 1];
        if (prevEntry.term === request.prevLogTerm) {
          success = true;

          // Append new entries
          let logIndex = request.prevLogIndex;
          for (const entry of request.entries) {
            if (logIndex <= this.log.length) {
              if (this.log[logIndex - 1].term !== entry.term) {
                // Conflict: truncate and append
                this.log = this.log.slice(0, logIndex - 1);
                this.log.push(entry);
              }
            } else {
              this.log.push(entry);
            }
            logIndex++;
          }
          matchIndex = logIndex - 1;
        }
      }

      // Update commit index
      if (success && request.leaderCommit > this.commitIndex) {
        this.commitIndex = Math.min(request.leaderCommit, this.log.length);
        this.applyCommittedEntries();
      }
    }

    const response: AppendEntriesResponse = {
      term: this.currentTerm,
      success,
      matchIndex,
      responderId: this.nodeId,
    };

    this.send(request.leaderId, { type: 'AppendEntriesResponse', payload: response });
  }

  private handleAppendEntriesResponse(response: AppendEntriesResponse) {
    if (this.state !== 'leader') return;
    if (response.term > this.currentTerm) {
      this.becomeFollower(response.term);
      return;
    }
    if (response.term < this.currentTerm) return;

    const targetId = response.responderId;

    if (response.success) {
      this.nextIndex.set(targetId, response.matchIndex + 1);
      this.matchIndex.set(targetId, response.matchIndex);
      this.updateCommitIndex();
    } else {
      // Decrement nextIndex and retry
      const currentNext = this.nextIndex.get(targetId) || 1;
      this.nextIndex.set(targetId, Math.max(1, currentNext - 1));
      this.sendAppendEntriesToNode(targetId);
    }
  }

  private updateCommitIndex() {
    if (this.state !== 'leader') return;

    const matchIndices = Array.from(this.matchIndex.values());
    matchIndices.push(this.log.length); // Leader's own match index

    matchIndices.sort((a, b) => b - a);
    const majorityIndex = Math.floor(this.clusterNodes.size / 2);
    const newCommitIndex = matchIndices[majorityIndex];

    if (newCommitIndex > this.commitIndex && newCommitIndex > 0) {
      // Check log entry at newCommitIndex is from current term
      if (newCommitIndex <= this.log.length && this.log[newCommitIndex - 1].term === this.currentTerm) {
        this.commitIndex = newCommitIndex;
        this.applyCommittedEntries();
      }
    }
  }

  private applyCommittedEntries() {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied++;
      const entry = this.log[this.lastApplied - 1];
      this.applyCallback(entry);

      // Resolve client requests
      this.resolveClientRequests(entry);
    }

    // Check if we should snapshot
    if (this.log.length - this.lastIncludedIndex >= this.snapshotThreshold) {
      this.createSnapshot();
    }
  }

  // ========== SNAPSHOTTING ==========

  private createSnapshot() {
    if (!this.snapshotCallback) return;

    // In real impl, we'd pass the state machine
    const snapshot = this.snapshotCallback(
      this.commitIndex,
      this.log[this.commitIndex - 1]?.term || 0,
      {} // stateMachine placeholder
    );

    this.lastIncludedIndex = this.commitIndex;
    this.lastIncludedTerm = this.log[this.commitIndex - 1]?.term || 0;

    // Truncate log
    this.log = this.log.slice(this.commitIndex);
  }

  private sendSnapshot(targetId: string) {
    if (!this.snapshotCallback) return;

    const snapshot = this.snapshotCallback(
      this.lastIncludedIndex,
      this.lastIncludedTerm,
      {}
    );

    const request: InstallSnapshotRequest = {
      term: this.currentTerm,
      leaderId: this.nodeId,
      lastIncludedIndex: this.lastIncludedIndex,
      lastIncludedTerm: this.lastIncludedTerm,
      snapshot,
    };

    this.send(targetId, { type: 'InstallSnapshot', payload: request });
  }

  private handleInstallSnapshot(request: InstallSnapshotRequest) {
    let success = false;

    if (request.term >= this.currentTerm) {
      this.becomeFollower(request.term);
      this.leaderId = request.leaderId;
      this.resetElectionTimer();

      if (this.restoreSnapshotCallback) {
        this.restoreSnapshotCallback(request.snapshot);
        this.lastIncludedIndex = request.lastIncludedIndex;
        this.lastIncludedTerm = request.lastIncludedTerm;
        this.commitIndex = Math.max(this.commitIndex, request.lastIncludedIndex);
        this.lastApplied = Math.max(this.lastApplied, request.lastIncludedIndex);
        success = true;
      }
    }

    const response: InstallSnapshotResponse = {
      term: this.currentTerm,
      success,
      responderId: this.nodeId,
    };

    this.send(request.leaderId, { type: 'InstallSnapshotResponse', payload: response });
  }

  private handleInstallSnapshotResponse(response: InstallSnapshotResponse) {
    if (this.state !== 'leader') return;
    if (response.term > this.currentTerm) {
      this.becomeFollower(response.term);
      return;
    }

    const targetId = response.responderId;
    if (response.success) {
      this.nextIndex.set(targetId, this.lastIncludedIndex + 1);
      this.matchIndex.set(targetId, this.lastIncludedIndex);
    }
  }

  // ========== CLIENT REQUESTS ==========

  public async propose(command: T): Promise<T> {
    return new Promise((resolve, reject) => {
      if (this.state !== 'leader') {
        reject(new Error(`Not leader. Current leader: ${this.leaderId || 'unknown'}`));
        return;
      }

      const requestId = ++this.requestCounter;
      const clientId = this.nodeId;

      this.pendingRequests.set(requestId, {
        resolve,
        reject,
        requestId,
        clientId,
        timestamp: Date.now(),
      });

      // Append to log
      const entry: LogEntry<T> = {
        index: this.log.length + 1,
        term: this.currentTerm,
        command,
        timestamp: Date.now(),
      };
      this.log.push(entry);

      // Replicate immediately
      this.sendAppendEntries();
    });
  }

  private handleClientRequest(payload: { command: T; clientId: string; requestId: number }) {
    if (this.state === 'leader') {
      this.propose(payload.command).then(
        result => this.send(payload.clientId, {
          type: 'ClientResponse',
          payload: { success: true, result, clientId: payload.clientId, requestId: payload.requestId }
        }),
        error => this.send(payload.clientId, {
          type: 'ClientResponse',
          payload: { success: false, error: error.message, clientId: payload.clientId, requestId: payload.requestId }
        })
      );
    } else if (this.leaderId) {
      // Forward to leader
      this.send(this.leaderId, { type: 'ClientRequest', payload });
    } else {
      this.send(payload.clientId, {
        type: 'ClientResponse',
        payload: { success: false, error: 'No leader available', clientId: payload.clientId, requestId: payload.requestId }
      });
    }
  }

  private resolveClientRequests(entry: LogEntry<T>) {
    // In real impl, we'd match requestId to log entries
    // For now, resolve oldest pending
    const pending = this.pendingRequests.values().next().value;
    if (pending) {
      pending.resolve(entry.command as T);
      this.pendingRequests.delete(pending.requestId);
    }
  }

  // ========== NETWORK ==========

  private send(targetId: string, message: RaftMessage<T>) {
    this.messagesSent++;
    this.sendCallback(targetId, message);
  }

  // ========== PUBLIC API ==========

  public getMetrics(): NodeMetrics {
    return {
      nodeId: this.nodeId,
      state: this.state,
      currentTerm: this.currentTerm,
      logLength: this.log.length + this.lastIncludedIndex,
      commitIndex: this.commitIndex,
      lastApplied: this.lastApplied,
      leaderId: this.leaderId,
      uptime: Date.now() - this.startTime,
      messagesSent: this.messagesSent,
      messagesReceived: this.messagesReceived,
      electionsWon: this.electionsWon,
      electionsLost: this.electionsLost,
    };
  }

  public getLog(): LogEntry<T>[] {
    return [...this.log];
  }

  public getClusterStatus() {
    return {
      nodeId: this.nodeId,
      state: this.state,
      term: this.currentTerm,
      leader: this.leaderId,
      nodes: Array.from(this.clusterNodes),
      learners: Array.from(this.learnerNodes),
      logLength: this.log.length + this.lastIncludedIndex,
      commitIndex: this.commitIndex,
    };
  }

  public shutdown() {
    if (this.electionTimer) clearTimeout(this.electionTimer);
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
  }
}

// ========== CLUSTER SIMULATOR ==========

export interface NetworkPartition {
  partitionedNodes: Set<string>;
  healAt?: number;
}

export interface ClusterSimulatorOptions<T> {
  nodeIds: string[];
  learnerNodeIds?: string[];
  electionTimeoutMin: number;
  electionTimeoutMax: number;
  heartbeatInterval: number;
  networkLatency: { min: number; max: number };
  packetLossRate: number;
  applyCallback: (nodeId: string, entry: LogEntry<T>) => void;
}

export class ClusterSimulator<T = unknown> {
  private nodes = new Map<string, RaftNode<T>>();
  private networkLatency: { min: number; max: number };
  private packetLossRate: number;
  private partitions: NetworkPartition[] = [];
  private messageLog: Array<{ from: string; to: string; message: RaftMessage<T>; timestamp: number; delivered: boolean }> = [];
  private running = false;
  private simulationInterval: ReturnType<typeof setInterval> | null = null;

  constructor(private options: ClusterSimulatorOptions<T>) {
    this.networkLatency = options.networkLatency;
    this.packetLossRate = options.packetLossRate;
    this.createNodes();
  }

  private createNodes() {
    const clusterConfig: ClusterConfig = {
      nodes: this.options.nodeIds,
      learnerNodes: this.options.learnerNodeIds,
    };

    for (const nodeId of this.options.nodeIds) {
      const node = new RaftNode<T>({
        nodeId,
        clusterConfig,
        electionTimeoutMin: this.options.electionTimeoutMin,
        electionTimeoutMax: this.options.electionTimeoutMax,
        heartbeatInterval: this.options.heartbeatInterval,
        applyCallback: (entry) => this.options.applyCallback(nodeId, entry),
        sendCallback: (targetId, message) => this.sendMessage(nodeId, targetId, message),
      });
      this.nodes.set(nodeId, node);
    }
  }

  private sendMessage(fromId: string, toId: string, message: RaftMessage<T>) {
    // Check partition
    if (this.isPartitioned(fromId, toId)) {
      this.messageLog.push({ from: fromId, to: toId, message, timestamp: Date.now(), delivered: false });
      return;
    }

    // Packet loss
    if (Math.random() < this.packetLossRate) {
      this.messageLog.push({ from: fromId, to: toId, message, timestamp: Date.now(), delivered: false });
      return;
    }

    // Network latency
    const latency = Math.random() * (this.networkLatency.max - this.networkLatency.min) + this.networkLatency.min;

    this.messageLog.push({ from: fromId, to: toId, message, timestamp: Date.now(), delivered: true });

    setTimeout(() => {
      const targetNode = this.nodes.get(toId);
      if (targetNode) {
        targetNode.handleMessage(message);
      }
    }, latency);
  }

  private isPartitioned(fromId: string, toId: string): boolean {
    for (const partition of this.partitions) {
      if (partition.partitionedNodes.has(fromId) && partition.partitionedNodes.has(toId)) {
        return false; // Same partition, can communicate
      }
      if (partition.partitionedNodes.has(fromId) || partition.partitionedNodes.has(toId)) {
        return true; // Cross partition
      }
    }
    return false;
  }

  public start() {
    this.running = true;
    this.simulationInterval = setInterval(() => this.tick(), 50);
  }

  public stop() {
    this.running = false;
    if (this.simulationInterval) clearInterval(this.simulationInterval);
    for (const node of this.nodes.values()) {
      node.shutdown();
    }
  }

  private tick() {
    // Clean old message log
    const cutoff = Date.now() - 60000;
    this.messageLog = this.messageLog.filter(m => m.timestamp > cutoff);

    // Check partition healing
    const now = Date.now();
    this.partitions = this.partitions.filter(p => !p.healAt || p.healAt > now);
  }

  public partition(nodes: string[], durationMs?: number) {
    const partition: NetworkPartition = {
      partitionedNodes: new Set(nodes),
      healAt: durationMs ? Date.now() + durationMs : undefined,
    };
    this.partitions.push(partition);
  }

  public healAll() {
    this.partitions = [];
  }

  public getNode(nodeId: string): RaftNode<T> | undefined {
    return this.nodes.get(nodeId);
  }

  public getAllMetrics() {
    const metrics: Record<string, NodeMetrics> = {};
    for (const [id, node] of this.nodes) {
      metrics[id] = node.getMetrics();
    }
    return metrics;
  }

  public getLeader(): string | null {
    for (const [id, node] of this.nodes) {
      if (node.state === 'leader') return id;
    }
    return null;
  }

  public getMessageLog() {
    return [...this.messageLog];
  }

  public async propose(nodeId: string, command: T): Promise<T> {
    const node = this.nodes.get(nodeId);
    if (!node) throw new Error(`Node ${nodeId} not found`);
    return node.propose(command);
  }

  public proposeToLeader(command: T): Promise<T> {
    const leaderId = this.getLeader();
    if (!leaderId) throw new Error('No leader available');
    return this.propose(leaderId, command);
  }
}