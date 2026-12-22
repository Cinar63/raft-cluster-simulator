/**
 * Visual Cluster Simulator using D3.js
 * Real-time visualization of Raft cluster state, log replication, leader election
 */

import * as d3 from 'd3';
import { ClusterSimulator, RaftNode } from './raft.js';
import { LogEntry, NodeState, NodeMetrics, RaftMessage, PersistentState, VolatileState } from './types.js';

export interface SimulatorUIOptions {
  container: string | HTMLElement;
  nodeCount?: number;
  learnerCount?: number;
  width?: number;
  height?: number;
  onLogUpdate?: (entries: LogEntry[]) => void;
  onMetricsUpdate?: (metrics: Record<string, NodeMetrics>) => void;
  onMessageLog?: (messages: Array<{ from: string; to: string; message: RaftMessage; timestamp: number; delivered: boolean }>) => void;
}

interface NodeVisualState {
  nodeId: string;
  x: number;
  y: number;
  vx: number;
  vy: number;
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

export class SimulatorUI {
  private container: HTMLElement;
  private svg!: d3.Selection<SVGSVGElement, unknown, null, undefined>;
  private simulation!: d3.Simulation<NodeVisualState, undefined>;
  private clusterSim!: ClusterSimulator<unknown>;
  private nodeElements: Map<string, d3.Selection<SVGGElement, NodeVisualState, SVGGElement, unknown>> = new Map();
  private linkElements: Map<string, d3.Selection<SVGLineElement, unknown, SVGGElement, unknown>> = new Map();
  private logEntries: LogEntry[] = [];
  private messageLog: Array<{ from: string; to: string; message: RaftMessage; timestamp: number; delivered: boolean }> = [];
  private animationFrame: number | null = null;
  private width: number;
  private height: number;
  private nodeRadius = 40;
  private pulseAnim!: d3.Selection<SVGAnimateElement, unknown, null, undefined>;

  // Color scheme
  private stateColors: Record<NodeState, string> = {
    follower: '#64748b',  // slate
    candidate: '#f59e0b', // amber
    leader: '#10b981',    // emerald
  };

  private stateLabels: Record<NodeState, string> = {
    follower: 'FOLLOWER',
    candidate: 'CANDIDATE',
    leader: 'LEADER',
  };

  constructor(private options: SimulatorUIOptions) {
    this.container = typeof options.container === 'string'
      ? document.querySelector(options.container)!
      : options.container;
    this.width = options.width || this.container.clientWidth || 800;
    this.height = options.height || this.container.clientHeight || 600;

    this.initSVG();
    this.initCluster();
    this.startRenderLoop();
  }

  private initSVG() {
    // Clear container
    this.container.innerHTML = '';

    // Create SVG
    this.svg = d3.select(this.container)
      .append('svg')
      .attr('width', '100%')
      .attr('height', '100%')
      .attr('viewBox', `0 0 ${this.width} ${this.height}`)
      .style('background', '#0f172a')
      .style('font-family', 'ui-monospace, SFMono-Regular, Menlo, monospace');

    // Definitions for gradients, markers
    const defs = this.svg.append('defs');

    // Node gradients
    for (const [state, color] of Object.entries(this.stateColors)) {
      const grad = defs.append('radialGradient')
        .attr('id', `grad-${state}`)
        .attr('cx', '30%')
        .attr('cy', '30%')
        .attr('r', '70%');
      grad.append('stop').attr('offset', '0%').attr('stop-color', d3.color(color)!.brighter(0.5).toString());
      grad.append('stop').attr('offset', '100%').attr('stop-color', color);
    }

    // Link gradient
    const linkGrad = defs.append('linearGradient').attr('id', 'grad-link').attr('gradientUnits', 'userSpaceOnUse');
    linkGrad.append('stop').attr('offset', '0%').attr('stop-color', '#10b981').attr('stop-opacity', 0.8);
    linkGrad.append('stop').attr('offset', '100%').attr('stop-color', '#64748b').attr('stop-opacity', 0.3);

    // Arrow marker for messages
    defs.append('marker')
      .attr('id', 'arrow-message')
      .attr('viewBox', '0 -5 10 10')
      .attr('refX', 8)
      .attr('refY', 0)
      .attr('markerWidth', 6)
      .attr('markerHeight', 6)
      .attr('orient', 'auto')
      .append('path')
      .attr('d', 'M0,-5L10,0L0,5')
      .attr('fill', '#22d3ee');

    defs.append('marker')
      .attr('id', 'arrow-message-dropped')
      .attr('viewBox', '0 -5 10 10')
      .attr('refX', 8)
      .attr('refY', 0)
      .attr('markerWidth', 6)
      .attr('markerHeight', 6)
      .attr('orient', 'auto')
      .append('path')
      .attr('d', 'M0,-5L10,0L0,5')
      .attr('fill', '#ef4444')
      .attr('opacity', 0.5);

    // Pulse animation for leader
    this.pulseAnim = defs.append('animate')
      .attr('attributeName', 'r')
      .attr('values', '40;48;40')
      .attr('dur', '2s')
      .attr('repeatCount', 'indefinite');

    // Groups
    this.svg.append('g').attr('class', 'links');
    this.svg.append('g').attr('class', 'nodes');
    this.svg.append('g').attr('class', 'messages');
    this.svg.append('g').attr('class', 'partitions');

    // Force simulation - tuned for stability
    this.simulation = d3.forceSimulation<NodeVisualState>()
      .force('link', d3.forceLink<NodeVisualState, d3.SimulationLinkDatum<NodeVisualState>>()
        .id((d: NodeVisualState) => d.nodeId)
        .distance(180)
        .strength(0.7))
      .force('charge', d3.forceManyBody().strength(-150))
      .force('center', d3.forceCenter(this.width / 2, this.height / 2).strength(0.1))
      .force('collision', d3.forceCollide().radius(this.nodeRadius + 15).strength(0.8))
      .velocityDecay(0.6)
      .on('tick', () => this.tick());
  }

  private initCluster() {
    const nodeCount = this.options.nodeCount || 5;
    const learnerCount = this.options.learnerCount || 0;
    const nodeIds = Array.from({ length: nodeCount }, (_, i) => `node-${i + 1}`);
    const learnerIds = Array.from({ length: learnerCount }, (_, i) => `learner-${i + 1}`);

    this.clusterSim = new ClusterSimulator<unknown>({
      nodeIds,
      learnerNodeIds: learnerIds,
      electionTimeoutMin: 1500,
      electionTimeoutMax: 3000,
      heartbeatInterval: 500,
      networkLatency: { min: 10, max: 100 },
      packetLossRate: 0.05,
      applyCallback: (nodeId, entry) => {
        const entryCommand = entry.command as Record<string, unknown>;
        this.logEntries.push({ ...entry, command: { ...entryCommand, _nodeId: nodeId } });
        if (this.logEntries.length > 100) this.logEntries.shift();
        this.options.onLogUpdate?.([...this.logEntries].reverse());
      },
    });

    // Initialize node positions
    for (const nodeId of nodeIds) {
      const angle = (Math.PI * 2 / nodeIds.length) * nodeIds.indexOf(nodeId);
      const r = Math.min(this.width, this.height) * 0.3;
      const x = this.width / 2 + r * Math.cos(angle);
      const y = this.height / 2 + r * Math.sin(angle);
      this.nodeElements.set(nodeId, null as any); // placeholder
    }

    this.clusterSim.start();
    this.updateNodes();
  }

  private updateNodes() {
    const metrics = this.clusterSim.getAllMetrics() as Record<string, NodeMetrics>;
    const nodesData: NodeVisualState[] = Object.values(metrics).map(m => ({
      nodeId: m.nodeId,
      x: (this.nodeElements.get(m.nodeId)?.datum()?.x) || this.width / 2,
      y: (this.nodeElements.get(m.nodeId)?.datum()?.y) || this.height / 2,
      vx: (this.nodeElements.get(m.nodeId)?.datum()?.vx) || 0,
      vy: (this.nodeElements.get(m.nodeId)?.datum()?.vy) || 0,
      state: m.state,
      currentTerm: m.currentTerm,
      logLength: m.logLength,
      commitIndex: m.commitIndex,
      lastApplied: m.lastApplied,
      leaderId: m.leaderId,
      uptime: m.uptime,
      messagesSent: m.messagesSent,
      messagesReceived: m.messagesReceived,
      electionsWon: m.electionsWon,
      electionsLost: m.electionsLost,
    }));

    // Update simulation nodes
    this.simulation.nodes(nodesData);

    // Update links
    const links: Array<{ source: string; target: string }> = [];
    const allMetrics = this.clusterSim.getAllMetrics() as Record<string, NodeMetrics>;
    for (const nodeId of Object.keys(allMetrics)) {
      const node = this.clusterSim.getNode(nodeId);
      if (node) {
        for (const otherId of Object.keys(allMetrics)) {
          if (otherId !== nodeId) {
            links.push({ source: nodeId, target: otherId });
          }
        }
      }
    }

    // Update force links - d3 forceLink expects link datum with source/target as node references
    const nodeMap = new Map(nodesData.map((d, i) => [d.nodeId, d]));
    const forceLinks = links.map(l => ({
      source: nodeMap.get(l.source)!,
      target: nodeMap.get(l.target)!,
    }));
    (this.simulation.force('link') as d3.ForceLink<NodeVisualState, d3.SimulationLinkDatum<NodeVisualState>>)
      .links(forceLinks);

    // Render nodes
    const nodeGroup = this.svg.select('.nodes');
    const nodeSelection = nodeGroup.selectAll<SVGGElement, NodeVisualState>('g.node')
      .data(nodesData, (d: NodeVisualState) => d.nodeId);

    // Enter
    const nodeEnter = nodeSelection.enter()
      .append('g')
      .attr('class', 'node')
      .attr('transform', d => `translate(${d.x},${d.y})`)
      .call(d3.drag<SVGGElement, NodeVisualState>()
        .on('start', (event, d) => {
          if (!event.active) this.simulation.alphaTarget(0.3).restart();
          d.vx = 0; d.vy = 0;
        })
        .on('drag', (event, d) => {
          d.x = event.x; d.y = event.y;
        })
        .on('end', (event, d) => {
          if (!event.active) this.simulation.alphaTarget(0);
        }));

    // Circle
    nodeEnter.append('circle')
      .attr('r', this.nodeRadius)
      .attr('fill', d => `url(#grad-${d.state})`)
      .attr('stroke', d => this.stateColors[d.state])
      .attr('stroke-width', 3);

    // Add pulse animation for leader
    nodeEnter.filter((d: NodeVisualState) => d.state === 'leader')
      .select('circle')
      .append('animate')
      .attr('attributeName', 'r')
      .attr('values', '40;48;40')
      .attr('dur', '2s')
      .attr('repeatCount', 'indefinite');

    // State label
    nodeEnter.append('text')
      .attr('class', 'state-label')
      .attr('y', -this.nodeRadius - 8)
      .attr('text-anchor', 'middle')
      .attr('font-size', '11px')
      .attr('font-weight', '600')
      .attr('fill', '#94a3b8')
      .text(d => this.stateLabels[d.state]);

    // Node ID
    nodeEnter.append('text')
      .attr('class', 'node-id')
      .attr('y', 4)
      .attr('text-anchor', 'middle')
      .attr('font-size', '13px')
      .attr('font-weight', '700')
      .attr('fill', '#f8fafc')
      .text(d => d.nodeId);

    // Term
    nodeEnter.append('text')
      .attr('class', 'term')
      .attr('y', 22)
      .attr('text-anchor', 'middle')
      .attr('font-size', '11px')
      .attr('fill', '#64748b')
      .text(d => `Term ${d.currentTerm}`);

    // Log length
    nodeEnter.append('text')
      .attr('class', 'log-len')
      .attr('y', 38)
      .attr('text-anchor', 'middle')
      .attr('font-size', '10px')
      .attr('fill', '#475569')
      .text(d => `Log: ${d.logLength} | Commit: ${d.commitIndex}`);

    // Metrics
    nodeEnter.append('text')
      .attr('class', 'metrics')
      .attr('y', 54)
      .attr('text-anchor', 'middle')
      .attr('font-size', '9px')
      .attr('fill', '#334155')
      .text(d => `↑${d.messagesSent} ↓${d.messagesReceived} ✓${d.electionsWon} ✗${d.electionsLost}`);

    // Update existing
    const nodeUpdate = nodeSelection.merge(nodeEnter);
    nodeUpdate.select('circle')
      .transition().duration(300)
      .attr('fill', d => `url(#grad-${d.state})`)
      .attr('stroke', d => this.stateColors[d.state]);

    nodeUpdate.select('.state-label')
      .text(d => this.stateLabels[d.state])
      .attr('fill', d => this.stateColors[d.state]);

    nodeUpdate.select('.term').text(d => `Term ${d.currentTerm}`);
    nodeUpdate.select('.log-len').text(d => `Log: ${d.logLength} | Commit: ${d.commitIndex}`);
    nodeUpdate.select('.metrics').text(d => `↑${d.messagesSent} ↓${d.messagesReceived} ✓${d.electionsWon} ✗${d.electionsLost}`);

    // Exit
    nodeSelection.exit().remove();

    // Store references - use datum() instead of __data__
    nodeUpdate.each(function(d) {
      // biome-ignore lint/complexity/noThisInStatic: d3 context
      const sel = d3.select(this);
      // Store nodeId on element for lookup
      sel.attr('data-node-id', d.nodeId);
    });

    // Render links
    this.renderLinks(links);

    // Render messages
    this.renderMessages();

    // Emit metrics
    this.options.onMetricsUpdate?.(metrics);
  }

  private renderLinks(links: Array<{ source: string; target: string }>) {
    const linkGroup = this.svg.select('.links');
    const leaderId = this.clusterSim.getLeader();

    const linkData = links.map(l => ({
      source: l.source,
      target: l.target,
      isLeaderLink: l.source === leaderId || l.target === leaderId,
    }));

    const linkSelection = linkGroup.selectAll<SVGLineElement, typeof linkData[0]>('line')
      .data(linkData, d => `${d.source}-${d.target}`);

    linkSelection.enter()
      .append('line')
      .attr('stroke', d => d.isLeaderLink ? 'url(#grad-link)' : '#1e293b')
      .attr('stroke-width', d => d.isLeaderLink ? 2 : 1)
      .attr('stroke-dasharray', d => d.isLeaderLink ? '8,4' : '4,4')
      .attr('opacity', 0.6)
      .merge(linkSelection);

    linkSelection.exit().remove();
  }

  private renderMessages() {
    const messages = this.clusterSim.getMessageLog().slice(-30);
    this.messageLog = messages;

    const msgGroup = this.svg.select('.messages');

    // Clear old messages
    msgGroup.selectAll('*').remove();

    for (const msg of messages) {
      const fromNode = this.getNodePosition(msg.from);
      const toNode = this.getNodePosition(msg.to);

      if (!fromNode || !toNode) continue;

      const isLeader = this.clusterSim.getLeader() === msg.from;
      const color = msg.delivered ? '#22d3ee' : '#ef4444';
      const marker = msg.delivered ? 'url(#arrow-message)' : 'url(#arrow-message-dropped)';

      const line = msgGroup.append('line')
        .attr('x1', fromNode.x)
        .attr('y1', fromNode.y)
        .attr('x2', fromNode.x)
        .attr('y2', fromNode.y)
        .attr('stroke', color)
        .attr('stroke-width', 2)
        .attr('stroke-dasharray', msg.delivered ? 'none' : '4,2')
        .attr('marker-end', marker)
        .attr('opacity', 0);

      // Animate
      line.transition()
        .delay(Math.random() * 200)
        .duration(800)
        .attr('x2', toNode.x)
        .attr('y2', toNode.y)
        .attr('opacity', 0.8)
        .transition()
        .duration(300)
        .attr('opacity', 0)
        .remove();
    }

    this.options.onMessageLog?.(messages);
  }

  private getNodePosition(nodeId: string): { x: number; y: number } | null {
    const node = this.svg.select('.nodes').selectAll<SVGGElement, NodeVisualState>('g.node').filter((d: NodeVisualState) => d.nodeId === nodeId).node();
    if (node) {
      const transform = d3.select(node).attr('transform');
      const match = transform?.match(/translate\(([^,]+),([^)]+)\)/);
      if (match) return { x: parseFloat(match[1]), y: parseFloat(match[2]) };
    }
    return null;
  }

  private tick() {
    // Update node positions
    this.svg.select('.nodes').selectAll<SVGGElement, NodeVisualState>('g.node')
      .attr('transform', d => `translate(${d.x},${d.y})`);

    // Update link positions
    this.svg.select('.links').selectAll<SVGLineElement, { source: NodeVisualState; target: NodeVisualState }>('line')
      .attr('x1', (d: any) => d.source.x)
      .attr('y1', (d: any) => d.source.y)
      .attr('x2', (d: any) => d.target.x)
      .attr('y2', (d: any) => d.target.y);
  }

  private startRenderLoop() {
    const loop = () => {
      this.updateNodes();
      this.animationFrame = requestAnimationFrame(loop);
    };
    loop();
  }

  // Public API

  public async propose(command: unknown) {
    return this.clusterSim.proposeToLeader(command);
  }

  public partition(nodes: string[], durationMs?: number) {
    this.clusterSim.partition(nodes, durationMs);
    this.renderPartition(nodes);
  }

  private renderPartition(nodes: string[]) {
    const partitionGroup = this.svg.select('.partitions');
    partitionGroup.selectAll('*').remove();

    const positions = nodes.map(n => this.getNodePosition(n)).filter(Boolean) as { x: number; y: number }[];
    if (positions.length < 2) return;

    // Calculate bounding box
    const minX = Math.min(...positions.map(p => p.x)) - this.nodeRadius - 20;
    const maxX = Math.max(...positions.map(p => p.x)) + this.nodeRadius + 20;
    const minY = Math.min(...positions.map(p => p.y)) - this.nodeRadius - 20;
    const maxY = Math.max(...positions.map(p => p.y)) + this.nodeRadius + 20;

    partitionGroup.append('rect')
      .attr('x', minX)
      .attr('y', minY)
      .attr('width', maxX - minX)
      .attr('height', maxY - minY)
      .attr('rx', 16)
      .attr('fill', '#ef4444')
      .attr('fill-opacity', 0.08)
      .attr('stroke', '#ef4444')
      .attr('stroke-width', 2)
      .attr('stroke-dasharray', '8,4');

    partitionGroup.append('text')
      .attr('x', (minX + maxX) / 2)
      .attr('y', minY - 8)
      .attr('text-anchor', 'middle')
      .attr('font-size', '12px')
      .attr('font-weight', '600')
      .attr('fill', '#ef4444')
      .text('NETWORK PARTITION');
  }

  public healAll() {
    this.clusterSim.healAll();
    this.svg.select('.partitions').selectAll('*').remove();
  }

  public getClusterSim() {
    return this.clusterSim;
  }

  public getLogEntries() {
    return [...this.logEntries].reverse();
  }

  public destroy() {
    if (this.animationFrame) cancelAnimationFrame(this.animationFrame);
    this.clusterSim.stop();
    this.svg.remove();
  }

  public resize(width: number, height: number) {
    this.width = width;
    this.height = height;
    this.svg.attr('viewBox', `0 0 ${width} ${height}`);
    (this.simulation.force('center') as d3.ForceCenter<NodeVisualState>)
      .x(width / 2).y(height / 2);
    this.simulation.alpha(0.3).restart();
  }
}