/**
 * Raft Cluster Simulator - Main Entry Point
 * Interactive visualization of the Raft consensus algorithm
 */

import { SimulatorUI } from './simulator.js';
import { LogEntry, NodeMetrics } from './types.js';

// Global state
let simulator: SimulatorUI | null = null;
let commandCounter = 0;

// DOM elements
const elements = {
  logContainer: document.getElementById('log-entries') as HTMLDivElement,
  metricsContainer: document.getElementById('metrics-panel') as HTMLDivElement,
  messageLogContainer: document.getElementById('message-log') as HTMLDivElement,
  proposeInput: document.getElementById('propose-input') as HTMLInputElement,
  proposeBtn: document.getElementById('propose-btn') as HTMLButtonElement,
  partitionBtn: document.getElementById('partition-btn') as HTMLButtonElement,
  healBtn: document.getElementById('heal-btn') as HTMLButtonElement,
  partitionInput: document.getElementById('partition-input') as HTMLInputElement,
  nodeCountInput: document.getElementById('node-count') as HTMLInputElement,
  learnerCountInput: document.getElementById('learner-count') as HTMLInputElement,
  restartBtn: document.getElementById('restart-btn') as HTMLButtonElement,
  latencyMinInput: document.getElementById('latency-min') as HTMLInputElement,
  latencyMaxInput: document.getElementById('latency-max') as HTMLInputElement,
  packetLossInput: document.getElementById('packet-loss') as HTMLInputElement,
  electionMinInput: document.getElementById('election-min') as HTMLInputElement,
  electionMaxInput: document.getElementById('election-max') as HTMLInputElement,
  heartbeatInput: document.getElementById('heartbeat') as HTMLInputElement,
  leaderIndicator: document.getElementById('leader-indicator') as HTMLDivElement,
  termDisplay: document.getElementById('term-display') as HTMLSpanElement,
  commitIndexDisplay: document.getElementById('commit-index-display') as HTMLSpanElement,
  appliedDisplay: document.getElementById('applied-display') as HTMLSpanElement,
  clusterStatus: document.getElementById('cluster-status') as HTMLDivElement,
};

function formatCommand(cmd: unknown): string {
  try {
    return JSON.stringify(cmd, null, 2);
  } catch {
    return String(cmd);
  }
}

function renderLogEntry(entry: LogEntry) {
  const div = document.createElement('div');
  div.className = 'log-entry';
  div.innerHTML = `
    <div class="log-entry-header">
      <span class="log-index">#${entry.index}</span>
      <span class="log-term">Term ${entry.term}</span>
      <span class="log-time">${new Date(entry.timestamp).toLocaleTimeString()}</span>
    </div>
    <pre class="log-command">${formatCommand(entry.command)}</pre>
  `;
  return div;
}

function updateLog(entries: LogEntry[]) {
  if (!elements.logContainer) return;
  elements.logContainer.innerHTML = '';
  for (const entry of entries) {
    elements.logContainer.appendChild(renderLogEntry(entry));
  }
  // Auto-scroll to bottom (newest)
  elements.logContainer.scrollTop = elements.logContainer.scrollHeight;
}

function updateMetrics(metrics: Record<string, import('./types.js').NodeMetrics>) {
  if (!elements.metricsContainer) return;

  let html = '<table class="metrics-table"><thead><tr><th>Node</th><th>State</th><th>Term</th><th>Log</th><th>Commit</th><th>Applied</th><th>Msgs ↑/↓</th><th>Elections ✓/✗</th></tr></thead><tbody>';

  for (const [nodeId, m] of Object.entries(metrics)) {
    const stateClass = `state-${m.state}`;
    html += `
      <tr class="${stateClass}">
        <td><strong>${nodeId}</strong></td>
        <td><span class="state-badge ${stateClass}">${m.state.toUpperCase()}</span></td>
        <td>${m.currentTerm}</td>
        <td>${m.logLength}</td>
        <td>${m.commitIndex}</td>
        <td>${m.lastApplied}</td>
        <td>${m.messagesSent} / ${m.messagesReceived}</td>
        <td>${m.electionsWon} / ${m.electionsLost}</td>
      </tr>
    `;
  }

  html += '</tbody></table>';
  elements.metricsContainer.innerHTML = html;

  // Update leader indicator
  const leader = Object.entries(metrics).find(([, m]) => m.state === 'leader');
  if (leader) {
    const [leaderId, m] = leader;
    elements.leaderIndicator.textContent = `LEADER: ${leaderId} (Term ${m.currentTerm})`;
    elements.leaderIndicator.className = 'leader-indicator active';
    elements.termDisplay.textContent = String(m.currentTerm);
    elements.commitIndexDisplay.textContent = String(m.commitIndex);
    elements.appliedDisplay.textContent = String(m.lastApplied);
  } else {
    elements.leaderIndicator.textContent = 'NO LEADER - ELECTION IN PROGRESS';
    elements.leaderIndicator.className = 'leader-indicator no-leader';
  }
}

function updateMessageLog(messages: Array<{ from: string; to: string; message: any; timestamp: number; delivered: boolean }>) {
  if (!elements.messageLogContainer) return;

  const recent = messages.slice(-20).reverse();
  let html = '';

  for (const msg of recent) {
    const type = msg.message?.type || 'unknown';
    const color = msg.delivered ? 'delivered' : 'dropped';
    const time = new Date(msg.timestamp).toLocaleTimeString();
    html += `
      <div class="msg-entry ${color}">
        <span class="msg-time">${time}</span>
        <span class="msg-from">${msg.from}</span>
        <span class="msg-arrow">→</span>
        <span class="msg-to">${msg.to}</span>
        <span class="msg-type">${type}</span>
        <span class="msg-status">${msg.delivered ? '✓' : '✗'}</span>
      </div>
    `;
  }

  elements.messageLogContainer.innerHTML = html;
}

function updateClusterStatus() {
  if (!simulator || !elements.clusterStatus) return;
  const sim = simulator.getClusterSim();
  const leader = sim.getLeader();
  const metrics = sim.getAllMetrics() as Record<string, NodeMetrics>;

  const nodeStatuses = Object.entries(metrics).map(([id, m]) =>
    `<span class="node-status ${m.state}">${id}: ${m.state.toUpperCase()}</span>`
  ).join(' ');

  elements.clusterStatus.innerHTML = `
    <div>Leader: <strong>${leader || 'NONE'}</strong></div>
    <div>${nodeStatuses}</div>
  `;
}

async function initSimulator() {
  const container = document.getElementById('simulator-canvas')!;

  // Get config from inputs
  const nodeCount = parseInt(elements.nodeCountInput?.value || '5');
  const learnerCount = parseInt(elements.learnerCountInput?.value || '0');
  const latencyMin = parseInt(elements.latencyMinInput?.value || '10');
  const latencyMax = parseInt(elements.latencyMaxInput?.value || '100');
  const packetLoss = parseFloat(elements.packetLossInput?.value || '0.05');
  const electionMin = parseInt(elements.electionMinInput?.value || '1500');
  const electionMax = parseInt(elements.electionMaxInput?.value || '3000');
  const heartbeat = parseInt(elements.heartbeatInput?.value || '500');

  if (simulator) {
    simulator.destroy();
  }

  simulator = new SimulatorUI({
    container,
    nodeCount,
    learnerCount,
    width: container.clientWidth,
    height: container.clientHeight,
    onLogUpdate: updateLog,
    onMetricsUpdate: updateMetrics,
    onMessageLog: updateMessageLog,
  });

  // Apply config to cluster simulator
  // Note: ClusterSimulator doesn't expose config setters, would need to restart

  // Periodic cluster status update
  setInterval(updateClusterStatus, 500);

  // Handle resize
  const resizeObserver = new ResizeObserver(() => {
    if (simulator) {
      simulator.resize(container.clientWidth, container.clientHeight);
    }
  });
  resizeObserver.observe(container);
}

async function handlePropose() {
  if (!simulator) return;

  const input = elements.proposeInput.value.trim();
  if (!input) return;

  let command: unknown;
  try {
    command = JSON.parse(input);
  } catch {
    command = { type: 'custom', value: input, timestamp: Date.now() };
  }

  elements.proposeBtn.disabled = true;
  elements.proposeBtn.textContent = 'Proposing...';

  try {
    const commandWithId = { ...command as Record<string, unknown>, _id: ++commandCounter };
    const result = await simulator.propose(commandWithId);
    console.log('Propose result:', result);
    elements.proposeInput.value = '';
  } catch (error) {
    console.error('Propose failed:', error);
    alert(`Propose failed: ${error instanceof Error ? error.message : String(error)}`);
  } finally {
    elements.proposeBtn.disabled = false;
    elements.proposeBtn.textContent = 'Propose Command';
  }
}

function handlePartition() {
  if (!simulator) return;

  const input = elements.partitionInput.value.trim();
  if (!input) return;

  const nodes = input.split(',').map(s => s.trim()).filter(Boolean);
  if (nodes.length === 0) return;

  simulator.partition(nodes, 30000); // 30 second partition
  elements.partitionInput.value = '';
}

function handleHeal() {
  if (!simulator) return;
  simulator.healAll();
}

async function handleRestart() {
  await initSimulator();
}

// Event listeners
document.addEventListener('DOMContentLoaded', () => {
  // Initialize
  initSimulator();

  // Propose button
  elements.proposeBtn?.addEventListener('click', handlePropose);
  elements.proposeInput?.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') handlePropose();
  });

  // Partition button
  elements.partitionBtn?.addEventListener('click', handlePartition);
  elements.partitionInput?.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') handlePartition();
  });

  // Heal button
  elements.healBtn?.addEventListener('click', handleHeal);

  // Restart button
  elements.restartBtn?.addEventListener('click', handleRestart);

  // Quick command buttons
  document.querySelectorAll('.quick-cmd').forEach(btn => {
    btn.addEventListener('click', () => {
      const cmd = (btn as HTMLButtonElement).dataset.cmd;
      if (cmd) {
        elements.proposeInput!.value = cmd;
        handlePropose();
      }
    });
  });

  // Keyboard shortcuts
  document.addEventListener('keydown', (e) => {
    if (e.target instanceof HTMLInputElement) return;
    switch (e.key) {
      case 'p': elements.proposeInput?.focus(); break;
      case 'h': handleHeal(); break;
      case 'r': handleRestart(); break;
    }
  });
});

// Handle page unload
window.addEventListener('beforeunload', () => {
  if (simulator) simulator.destroy();
});

// Export for debugging
declare global {
  interface Window {
    __RAFT_SIM__: {
      simulator: SimulatorUI | null;
      propose: (cmd: unknown) => Promise<unknown>;
      partition: (nodes: string[], duration?: number) => void;
      heal: () => void;
      restart: () => Promise<void>;
    };
  }
}

window.__RAFT_SIM__ = {
  get simulator() { return simulator; },
  propose: handlePropose,
  partition: handlePartition,
  heal: handleHeal,
  restart: handleRestart,
};