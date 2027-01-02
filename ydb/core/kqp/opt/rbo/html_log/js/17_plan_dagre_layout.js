import { TraceWorkerProtocol, createTraceWorkerProtocol, TraceWorkerJob } from './00_trace_worker_protocol.js';
import { createTraceBlobWorker } from './04_core_services.js';
import { currentTraceGeneration } from './12_runtime.js';
import { finishBounds } from './17_plan_graph_layout.js';

/** @import { DagreLayoutJob, DagreLayoutRequest, DagreNumericEngine, DagreNumericGraph } from './types/graph' */
/** @import { DagreNumericInput, DagreNumericOutput, PlanGraph, PlanGraphLayout } from './types/graph' */
/** @import { TraceWorkerPort, TraceWorkerRequest } from './types/services' */

// The build wraps the already bundled vendor source in this reusable factory.

/* Stringified into a worker. All values crossing that boundary are numeric;
 * the vendor receives local identities and fresh labels, never producer nodes. */

/**
 * @param {DagreNumericInput} input
 * @param {DagreNumericEngine} engine
 * @param {() => Promise<void>} [pause]
 * @returns {DagreNumericOutput | Promise<DagreNumericOutput>}
 */
function computeDagreGeometry(input, engine,
    pause, maxExpanded = 500000) {
    const graph = new engine.graphlib.Graph({ directed: true, multigraph: true });
    const large = input.expanded > 1200;
    // Rank shared inputs as soon as every consumer has appeared. Dagre's
    // longest-path works back from sinks, so reverse both the edges and
    // the rank direction. Ordinary trees can stay compact and centered.
    const shared = input.edges.length >= input.nodes.length;
    const pipeline = !shared && input.edges.length > 0 &&
        new Set(input.edges.map(edge => edge.from)).size === input.edges.length;
    const reversed = shared && !input.compactRanks;
    const ranker = reversed ? 'longest-path' : large ? 'tight-tree' : 'network-simplex';
    // Dagre already computes all four horizontal alignments on modest DAGs.
    // Balance them to shorten shared-input detours. Keep a single sweep on
    // very large graphs, and align a broad root with one immediate branch.
    const broad = reversed && input.edges.filter(edge => edge.from === 0).length >= 6;
    const single = broad || (shared ? input.expanded > 3000 : large);
    graph.setGraph({ rankdir: reversed ? 'BT' : 'TB',
        ...(single ? /** @type {const} */ ({ align: broad ? 'DL' : 'UL' }) : {}),
        ...((shared || !large && !pipeline) && { alignroot: '0' }),
        ranker, ranksep: (shared ? 92 : pipeline ? 32 : 46) * (large ? 2 : 1), nodesep: 36,
        edgesep: 20, marginx: 24, marginy: 24 });
    graph.setDefaultEdgeLabel(() => ({}));
    input.nodes.forEach((node, i) => graph.setNode(String(i), { ...node }));
    input.edges.forEach(({ from, to }, i) => graph.setEdge(String(reversed ? to : from), String(reversed ? from : to),
        large ? { minlen: 0.5 } : {}, String(i)));
    const pending = engine.layout(graph, { ...(pause && { pause }), ...(large && { maxExpanded }) });
    const read = () => readDagreGeometry(input, graph, reversed);
    return pending ? pending.then(read) : read();
}

/**
 * @param {DagreNumericInput} input
 * @param {DagreNumericGraph} graph
 * @param {boolean} reversed
 * @returns {DagreNumericOutput}
 */
function readDagreGeometry(input, graph, reversed) {
    const positions = input.nodes.map((_, i) => {
        const { x, y } = graph.node(String(i));
        if (!Number.isFinite(x) || !Number.isFinite(y)) throw new Error('Dagre returned invalid node geometry');
        return { x, y };
    });
    // Dagre centers cards within each rank, including unequal-height cards.
    const rows = [...new Set(positions.map(point => point.y))].sort((a, b) => a - b);
    const ranks = new Map(rows.map((y, i) => [y, i]));
    const nodes = positions.map(point => ({ ...point, rank: /** @type {number} */ (ranks.get(point.y)) }));
    const halfHeight = rows.map(() => 0);
    nodes.forEach(({ rank }, i) => { halfHeight[rank] = Math.max(halfHeight[rank], input.nodes[i].height / 2); });
    /** @type {number[][]} */
    const incoming = input.nodes.map(() => []);
    /** @type {number[][]} */
    const outgoing = input.nodes.map(() => []);
    let firstLane = rows.length;
    input.edges.forEach(({ from, to }, i) => {
        incoming[to].push(i);
        outgoing[from].push(i);
        if (nodes[to].rank > nodes[from].rank + 1) firstLane = Math.min(firstLane, nodes[from].rank + 1);
    });
    // A wide list of shared inputs can center the top of the DAG over a
    // corridor of long links. Keep the opening rows over a real branch.
    // Only the sparse prefix above the first through lane can move freely.
    // Preserve Dagre's rank, sibling order, separation and all lower lanes.
    if (firstLane < rows.length && firstLane <= 8 && nodes[0].rank === 0) {
        const prefix = Array.from({ length: firstLane }, /** @returns {number[]} */ () => []);
        const root = nodes[0].x;
        let anchor = Infinity;
        nodes.forEach(({ rank, x }, i) => {
            if (rank < firstLane) prefix[rank].push(i);
            if (rank === firstLane && Math.abs(x - root) < Math.abs(anchor - root)) anchor = x;
        });
        if (Number.isFinite(anchor) && Math.abs(anchor - root) > 3 * input.nodes[0].width &&
            prefix[0].length === 1 && prefix.every(row => row.length <= 4)) {
            const { nodesep, marginx, width } = graph.graph();
            for (const row of prefix) {
                row.sort((a, b) => nodes[a].x - nodes[b].x);
                const span = row.reduce((sum, i) => sum + input.nodes[i].width + nodesep, -nodesep);
                let x = Math.max(marginx, Math.min(width - marginx - span, anchor - span / 2));
                for (const i of row) {
                    nodes[i].x = x + input.nodes[i].width / 2;
                    x += input.nodes[i].width + nodesep;
                }
            }
        }
    }
    const clearance = 10;
    const edges = input.edges.map((edge, i) => {
        const source = nodes[edge.from], target = nodes[edge.to];
        if (source.rank >= target.rank) throw new Error('Dagre reversed a plan input');
        const route = graph.edge({ v: String(reversed ? edge.to : edge.from),
            w: String(reversed ? edge.from : edge.to), name: String(i) }).points;
        if (reversed) route.reverse();
        if (route.length < 2 || route.some(point => !Number.isFinite(point.x) || !Number.isFinite(point.y))) {
            throw new Error('Dagre returned invalid input geometry');
        }
        const points = [{ x: source.x, y: source.y + input.nodes[edge.from].height / 2 }];
        // A dummy node at a card rank marks a free lane. Stay in that
        // lane across the whole rank. The extra half-rank waypoints from
        // Dagre are in empty space. Keeping them after assigning ports
        // would create a kink or double back on an otherwise straight link.
        for (let j = 1; j < route.length - 1; j++) {
            const point = route[j], rank = ranks.get(point.y);
            if (rank === undefined) continue;
            const offset = halfHeight[rank] + clearance;
            points.push({ x: point.x, y: point.y - offset }, { x: point.x, y: point.y + offset });
        }
        points.push({ x: target.x, y: target.y - input.nodes[edge.to].height / 2 });
        return points;
    });
    outgoing.forEach((uses, i) => {
        // Dagre reorders siblings to reduce crossings. Match physical ports
        // to the next lane without mutating input indices, badges, traversal
        // or copy order. Repeated inputs get distinct parallel tracks.
        uses.sort((a, b) => edges[a][1].x - edges[b][1].x || input.edges[a].input - input.edges[b].input);
        uses.forEach((ei, j) => {
            const points = edges[ei], start = points[0];
            start.x = nodes[i].x + input.nodes[i].width * ((j + 1) / (uses.length + 1) - 0.5);
            const height = halfHeight[nodes[i].rank];
            if (input.nodes[i].height / 2 < height) {
                points.splice(1, 0, { x: start.x, y: nodes[i].y + height + clearance });
            }
        });
    });
    incoming.forEach((uses, i) => {
        uses.sort((a, b) => edges[a][edges[a].length - 2].x - edges[b][edges[b].length - 2].x || a - b);
        const spacing = uses.length > 1 ? Math.min(16, input.nodes[i].width * 0.6 / (uses.length - 1)) : 0;
        uses.forEach((ei, j) => {
            const points = edges[ei], end = points[points.length - 1];
            end.x = nodes[i].x + (j - (uses.length - 1) / 2) * spacing;
            const height = halfHeight[nodes[i].rank];
            if (input.nodes[i].height / 2 < height) {
                points.splice(-1, 0, { x: end.x, y: nodes[i].y - height - clearance });
            }
        });
    });
    const { width, height } = graph.graph();
    if (!Number.isFinite(width) || !Number.isFinite(height) || width <= 0 || height <= 0) {
        throw new Error('Dagre returned invalid graph dimensions');
    }
    return { nodes, edges, width: Math.ceil(width), height: Math.ceil(height) };
}

/**
 * @param {PlanGraph} graph
 * @returns {DagreNumericInput}
 */
function dagreInput(graph) {
    // These are resource guards for pathological input, not visible-detail caps.
    // Merging two ASTs can add many links that span most of the plan.
    if (!graph.nodes.length || graph.nodes.length > 50000 || graph.edges.length > 150000) {
        throw new Error('Dagre graph size limit exceeded');
    }
    const degrees = graph.nodes.map(() => 0);
    const pending = graph.nodes.map(() => 0);
    /** @type {number[][]} */
    const targets = graph.nodes.map(() => []);
    for (const edge of graph.edges) {
        if (!Number.isInteger(edge.from) || !Number.isInteger(edge.to) || edge.from < 0 || edge.to < 0 ||
                edge.from >= graph.nodes.length || edge.to >= graph.nodes.length) throw new Error('Invalid Dagre input endpoint');
        degrees[edge.from]++;
        pending[edge.to]++;
        targets[edge.from].push(edge.to);
    }
    // Estimate the dummy nodes Dagre inserts for rank-skipping inputs.
    const ranks = graph.nodes.map(() => 0);
    const queue = pending.flatMap((count, i) => count === 0 ? [i] : []);
    for (let head = 0; head < queue.length; head++) {
        const from = queue[head];
        for (const to of targets[from]) {
            ranks[to] = Math.max(ranks[to], ranks[from] + 1);
            if (--pending[to] === 0) queue.push(to);
        }
    }
    if (queue.length !== graph.nodes.length) throw new Error('Dagre input must be acyclic');
    let expanded = graph.nodes.length + graph.edges.length;
    for (const edge of graph.edges) expanded += 2 * (ranks[edge.to] - ranks[edge.from] - 1);
    // A heavily reused leaf can stretch almost every input across the
    // whole plan. If this happens, estimate from the opposite end and
    // let Dagre tighten the ranks. The engine also checks the actual
    // expansion after ranking, before materializing any dummy chains.
    let compactRanks = false;
    if (expanded > 80000) {
        ranks.fill(0);
        for (let i = queue.length - 1; i >= 0; i--) {
            const from = queue[i];
            for (const to of targets[from]) ranks[from] = Math.max(ranks[from], ranks[to] + 1);
        }
        let alternate = graph.nodes.length + graph.edges.length;
        for (const edge of graph.edges) alternate += 2 * (ranks[edge.from] - ranks[edge.to] - 1);
        if (alternate < expanded) {
            compactRanks = true;
            expanded = alternate;
        }
    }
    if (expanded > 500000) throw new Error('Dagre rank expansion limit exceeded');
    for (const edge of graph.edges) {
        if (!Number.isInteger(edge.input) || edge.input < 0 || edge.input >= degrees[edge.from]) {
            throw new Error('Invalid Dagre input slot');
        }
    }
    return {
        expanded, compactRanks,
        nodes: graph.nodes.map(node => {
            if (!Number.isFinite(node.width) || !Number.isFinite(node.height) || node.width <= 0 || node.height <= 0) {
                throw new Error('Invalid Dagre card dimensions');
            }
            return { width: node.width, height: node.height };
        }),
        edges: graph.edges.map(({ from, to, input }) => ({ from, to, input }))
    };
}

// The preview and worker run the same engine. On the UI thread, cap work
// up front because individual ranking and positioning phases are synchronous.

/**
 * @param {DagreNumericInput} input
 * @param {() => Promise<void>} [pause]
 * @returns {DagreNumericOutput | Promise<DagreNumericOutput>}
 */
function computePlanGeometry(input, preview = false,
    pause) {
    if (preview && (input.nodes.length + input.edges.length > 80000 || (!input.compactRanks && input.expanded > 300000))) {
        throw new Error('Plan too large for this preview. Open the saved HTML for full graph layout.');
    }
    return computeDagreGeometry(input, createDagre(), pause, preview ? 300000 : 500000);
}

/**
 * @param {PlanGraph} graph
 * @param {DagreNumericOutput} geometry
 * @returns {PlanGraphLayout}
 */
function applyDagreGeometry(graph, geometry) {
    if (geometry.nodes.length !== graph.nodes.length || geometry.edges.length !== graph.edges.length) {
        throw new Error('Dagre returned incomplete geometry');
    }
    const nodes = graph.nodes.map((node, i) => ({ ...node, ...geometry.nodes[i],
        incoming: node.incoming.slice(), outgoing: node.outgoing.slice() }));
    const edges = graph.edges.map((edge, i) => {
        const result = { from: edge.from, to: edge.to, input: edge.input, points: geometry.edges[i].map(point => ({ ...point })),
            bounds: { left: 0, top: 0, right: 0, bottom: 0 } };
        finishBounds(result);
        return result;
    });
    return { nodes, edges, byId: new Map(graph.byId), width: geometry.width, height: geometry.height };
}

/** @returns {TraceWorkerPort} */
function createDagreWorker() {
    const source =
        'var createTraceWorkerProtocol = ' + createTraceWorkerProtocol.toString() + ';\n' +
        'var TraceWorkerProtocol = createTraceWorkerProtocol();\n' +
        'var createDagre = ' + createDagre.toString() + ';\n' +
        'var computeDagreGeometry = ' + computeDagreGeometry.toString() + ';\n' +
        'var readDagreGeometry = ' + readDagreGeometry.toString() + ';\n' +
        'var computePlanGeometry = ' + computePlanGeometry.toString() + ';\n' +
        'self.onmessage = function(event) {\n' +
        '  var request = event.data;\n' +
        '  try {\n' +
        '    if (request.operation !== "layout-plan-dagre") throw new Error("Unsupported graph layout operation");\n' +
        '    self.postMessage(TraceWorkerProtocol.resultForRequest(request, computePlanGeometry(request.payload)));\n' +
        '  } catch (error) { self.postMessage(TraceWorkerProtocol.errorForRequest(request, error)); }\n' +
        '};\n';
    return createTraceBlobWorker(source, undefined, /** @param {TraceWorkerRequest<DagreNumericInput>} request */ async (request, stopped) => {
        let last = performance.now();
        /** @returns {Promise<void>} */
        async function pause() {
            if (performance.now() - last < 16) return;
            await /** @type {Promise<void>} */ (new Promise(resolve => setTimeout(resolve, 0)));
            if (stopped()) throw new Error('Dagre layout canceled');
            last = performance.now();
        }
        return TraceWorkerProtocol.resultForRequest(request, await computePlanGeometry(request.payload, true, pause));
    });
}

/** @type {DagreLayoutJob[]} */
const queue = [];
/** @type {DagreLayoutJob | null} */
let active = null;
let disposing = false;

// Changing modes or reopening the same shape should not rerun an expensive
// layout. Both key and value are numeric geometry only. Every consumer gets
// fresh routes because comparison alignment can adjust individual points.
/** @type {Map<string, DagreNumericOutput>} */
const recentLayouts = new Map();

/**
 * @param {string} key
 * @param {DagreNumericOutput} geometry
 */
function rememberLayout(key, geometry) {
    if (geometry.nodes.length + geometry.edges.reduce((n, route) => n + route.length, 0) > 50000) return;
    recentLayouts.delete(key);
    recentLayouts.set(key, geometry);
    if (recentLayouts.size > 4) recentLayouts.delete(/** @type {string} */ (recentLayouts.keys().next().value));
}

/**
 * @param {DagreLayoutJob} job
 * @param {PlanGraphLayout | Error} result
 */
function settleDagreJob(job, result) {
    if (job.settled) return;
    job.settled = true;
    if (job.timer !== null) clearTimeout(job.timer);
    job.timer = null;
    job.worker?.cancel();
    job.worker = null;
    const index = queue.indexOf(job);
    if (index >= 0) queue.splice(index, 1);
    if (active === job) active = null;
    if (result instanceof Error) job.reject(result);
    else job.resolve(result);
    if (!disposing) startNextDagreJob();
}

function startNextDagreJob() {
    if (active !== null || disposing) return;
    const job = queue.shift();
    if (job === undefined) return;
    active = job;
    try {
        if (job.generation !== currentTraceGeneration()) throw new Error('Dagre layout belongs to an obsolete trace');
        const input = dagreInput(job.graph);
        const key = input.expanded > 300 && input.expanded <= 80000 ? JSON.stringify(input) : '';
        const cached = key ? recentLayouts.get(key) : undefined;
        if (!cached) {
            job.worker = TraceWorkerJob.oneShot(createDagreWorker(),
                'layout-plan-dagre', input, job.generation);
            const seconds = input.expanded > 80000 ? 45 : 20;
            job.timer = setTimeout(() => settleDagreJob(job, new Error('Dagre layout exceeded its ' + seconds +
                ' second time limit')), seconds * 1000);
        }
        (job.worker?.promise ?? Promise.resolve(cached)).then(geometry => {
            if (job.settled) return;
            try {
                if (!geometry) throw new Error('Dagre layout canceled');
                if (job.generation !== currentTraceGeneration()) throw new Error('Dagre layout belongs to an obsolete trace');
                const layout = applyDagreGeometry(job.graph, geometry);
                if (key) rememberLayout(key, geometry);
                settleDagreJob(job, layout);
            } catch (error) { settleDagreJob(job, error instanceof Error ? error : new Error(String(error))); }
        }, /** @param {unknown} error */ (error) => settleDagreJob(job, error instanceof Error ? error : new Error(String(error))));
    } catch (error) { settleDagreJob(job, error instanceof Error ? error : new Error(String(error))); }
}

/**
 * @param {PlanGraph} graph
 * @returns {DagreLayoutRequest}
 */
function requestDagreLayout(graph) {
    /** @type {DagreLayoutJob} */
    let job;
    /** @type {Promise<PlanGraphLayout>} */
    const promise = new Promise((resolve, reject) => {
        job = { graph, generation: currentTraceGeneration(), resolve, reject, worker: null, timer: null, settled: false };
        queue.push(job);
    });
    startNextDagreJob();
    return { promise, cancel: () => settleDagreJob(job, new Error('Dagre layout canceled')) };
}

function cancelDagreLayouts() {
    recentLayouts.clear();
    disposing = true;
    const pending = queue.splice(0);
    if (active !== null) pending.unshift(active);
    for (const job of pending) settleDagreJob(job, new Error('Dagre layout canceled'));
    disposing = false;
}

export { cancelDagreLayouts, requestDagreLayout };
