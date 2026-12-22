/**
 * Raft Consensus Algorithm Types
 * Based on "In Search of an Understandable Consensus Algorithm" (Ongaro & Ousterhout)
 */

export type NodeState = 'follower' | 'candidate' | 'leader';

export interface LogEntry<T = unknown> {
  index: number;
  term: number;
  command: T;
  timestamp: number;
}

export interface VoteRequest {
  term: number;
  candidateId: string;
  lastLogIndex: number;
  lastLogTerm: number;
}

export interface VoteResponse {
  term: number;
  voteGranted: boolean;
  voterId: string;
}

export interface AppendEntriesRequest<T = unknown> {
  term: number;
  leaderId: string;
  prevLogIndex: number;
  prevLogTerm: number;
  entries: LogEntry<T>[];
  leaderCommit: number;
}

export interface AppendEntriesResponse {
  term: number;
  success: boolean;
  matchIndex: number;
  responderId: string;
}

export interface InstallSnapshotRequest {
  term: number;
  leaderId: string;
  lastIncludedIndex: number;
  lastIncludedTerm: number;
  snapshot: Uint8Array;
}

export interface InstallSnapshotResponse {
  term: number;
  success: boolean;
  responderId: string;
}

export type RaftMessage<T = unknown> =
  | { type: 'RequestVote'; payload: VoteRequest }
  | { type: 'RequestVoteResponse'; payload: VoteResponse }
  | { type: 'AppendEntries'; payload: AppendEntriesRequest<T> }
  | { type: 'AppendEntriesResponse'; payload: AppendEntriesResponse }
  | { type: 'InstallSnapshot'; payload: InstallSnapshotRequest }
  | { type: 'InstallSnapshotResponse'; payload: InstallSnapshotResponse }
  | { type: 'ClientRequest'; payload: { command: T; clientId: string; requestId: number } }
  | { type: 'ClientResponse'; payload: { success: boolean; result?: T; error?: string; clientId: string; requestId: number } };

export interface ClusterConfig {
  nodes: string[];
  learnerNodes?: string[];
}

export interface PersistentState {
  currentTerm: number;
  votedFor: string | null;
  log: LogEntry[];
}

export interface VolatileState {
  commitIndex: number;
  lastApplied: number;
}

export interface LeaderVolatileState {
  nextIndex: Map<string, number>;
  matchIndex: Map<string, number>;
}

export interface NodeMetrics {
  nodeId: string;
  state: NodeState;
  currentTerm: number;
  logLength: number;
  commitIndex: number;
  lastApplied: number;
  leaderId: string | null;
  uptime: number;
  messagesSent: number;
  messagesReceived: number;
  electionsWon: number;
  electionsLost: number;
}