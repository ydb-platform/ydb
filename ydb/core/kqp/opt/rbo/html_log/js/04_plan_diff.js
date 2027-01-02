/** @import { DiffEdge, DiffGraph, PlanDiffEdgeStatus, PlanDiffFieldChange } from './types/comparison' */
/** @import { PlanDiffFieldChanges, PlanDiffMatch, PlanDiffModule, PlanDiffNodeChange } from './types/comparison' */
/** @import { PlanDiffOptions, PlanDiffResult, PlanDiffSide, PlanDiffSideResult } from './types/comparison' */
/** @import { PlanDiffStatistics, PlanDiffStatus, PlanMatchReason } from './types/comparison' */
/** @import { PlanNode, PlanNodeId } from './types/model' */

/* Semantic comparison of ordered DAGs. IDs anchor correspondence; local keys
 * only address a snapshot. No DOM, layout, unfolding, or producer mutation.
 * The factory is self-contained so the same code runs in the diff worker. */

/** @returns {PlanDiffModule} */
function createPlanDiffModule() {
    const MAX_NODES = 10000;
    const MAX_EDGES = 50000;
    const MAX_TEXT = 8 * 1024 * 1024;
    const MAX_WORK = 2000000;
    const CANDIDATES = 24;
    const REGION = 48;
    const NODE_COST = 100;
    const EDGE_COST = 24;
    const UNMATCHED = -1;

    /**
     * @param {number} count
     * @returns {boolean}
     */
    function withinNodeCountLimit(count) {
        return Number.isSafeInteger(count) && count >= 0 && count <= MAX_NODES;
    }

    /**
     * @param {number} a
     * @param {number} b
     * @returns {boolean}
     */
    function withinNodeCountLimits(a, b) {
        return withinNodeCountLimit(a) && withinNodeCountLimit(b);
    }

    /**
     * @param {Map<string, number>} table
     * @param {string} key
     * @returns {number}
     */
    function intern(table, key) {
        const found = table.get(key);
        if (found !== undefined) return found;
        const value = table.size;
        table.set(key, value);
        return value;
    }

    /**
     * @param {PlanNode} root
     * @param {Map<string, number>} payloads
     * @param {Map<string, number>} shapes
     * @returns {DiffGraph}
     */
    function index(root, payloads, shapes) {
        /** @type {PlanNode[]} */
        const nodes = [];
        /** @type {Map<PlanNodeId, number>} */
        const byId = new Map();
        const stack = [root];
        let text = 0;
        while (stack.length) {
            const node = /** @type {PlanNode} */ (stack.pop());
            if (byId.has(node.id)) throw new Error('Duplicate diff node identity');
            byId.set(node.id, nodes.length);
            nodes.push(node);
            text += node.op.length + node.l.length;
            for (const field of node.a) text += field.key.length + field.value.length;
            for (const label of node.inputLabels ?? []) text += label.length;
            if (nodes.length > MAX_NODES || text > MAX_TEXT) {
                throw new Error('Diff exceeds the node/content limit');
            }
            for (let i = node.c.length - 1; i >= 0; i--) {
                const child = node.c[i];
                if (!('ref' in child)) stack.push(child);
            }
        }

        /** @type {number[][]} */
        const inputs = nodes.map(() => []);
        /** @type {number[][]} */
        const incoming = nodes.map(() => []);
        /** @type {number[][]} */
        const outgoing = nodes.map(() => []);
        /** @type {DiffEdge[]} */
        const edges = [];
        nodes.forEach((node, from) => node.c.forEach((child, input) => {
            const to = byId.get('ref' in child ? child.ref : child.id);
            if (to === undefined) throw new Error('Diff references a missing node');
            if (edges.length >= MAX_EDGES) throw new Error('Diff exceeds the edge limit');
            inputs[from].push(to);
            outgoing[from].push(edges.length);
            incoming[to].push(edges.length);
            // Keep this normalization inside the self-contained worker factory.
            edges.push({ from, to, input, label: node.inputLabels?.[input] ?? String(input + 1) });
        }));

        // Intern fixed-size child codes, never recursively expanded strings.
        // These fingerprints describe content, not an isomorphism certificate.
        const payload = nodes.map(node => intern(payloads, JSON.stringify([node.op, node.l])));
        const shape = nodes.map(() => -1);
        const pendingInputs = inputs.map(children => children.length);
        const ready = nodes.flatMap((_, i) => pendingInputs[i] === 0 ? [i] : []);
        for (let head = 0; head < ready.length; head++) {
            const i = ready[head];
            shape[i] = intern(shapes, JSON.stringify([payload[i], inputs[i].map(child => shape[child])]));
            for (const edgeIndex of incoming[i]) {
                const parent = edges[edgeIndex].from;
                if (--pendingInputs[parent] === 0) ready.push(parent);
            }
        }
        if (ready.length !== nodes.length) throw new Error('Diff requires an acyclic plan');

        const tokens = nodes.map(node =>
            new Set((node.l.toLowerCase().match(/[\p{L}\p{N}_]+/gu) ?? []).slice(0, 64)));
        return { tree: root, nodes, byId, inputs, incoming, outgoing, edges, payload, shape, tokens };
    }

    /**
     * @param {readonly (string | number)[]} values
     * @returns {Map<string | number, number[]>}
     */
    function buckets(values) {
        /** @type {Map<string | number, number[]>} */
        const result = new Map();
        values.forEach((value, i) => {
            const bucket = result.get(value);
            if (bucket) bucket.push(i);
            else result.set(value, [i]);
        });
        return result;
    }

    // Rectangular Hungarian assignment (potentials method, 1-based internally).
    // Private dummy columns permit every row to remain unmatched; unused real
    // columns represent additions. Returns the column assigned to each row.

    /**
     * @param {readonly number[][]} cost
     * @returns {number[]}
     */
    function assign(cost) {
        const rows = cost.length;
        const columns = cost[0].length;
        const rowPotential = new Float64Array(rows + 1);
        const columnPotential = new Float64Array(columns + 1);
        const rowOfColumn = new Int32Array(columns + 1);
        const previousColumn = new Int32Array(columns + 1);
        for (let row = 1; row <= rows; row++) {
            rowOfColumn[0] = row;
            let column = 0;
            const slack = new Float64Array(columns + 1).fill(Infinity);
            const used = new Uint8Array(columns + 1);
            do {
                used[column] = 1;
                const currentRow = rowOfColumn[column];
                let delta = Infinity;
                let nextColumn = 0;
                for (let j = 1; j <= columns; j++) {
                    if (used[j]) continue;
                    const reduced = cost[currentRow - 1][j - 1] - rowPotential[currentRow] - columnPotential[j];
                    if (reduced < slack[j]) {
                        slack[j] = reduced;
                        previousColumn[j] = column;
                    }
                    if (slack[j] < delta) {
                        delta = slack[j];
                        nextColumn = j;
                    }
                }
                for (let j = 0; j <= columns; j++) {
                    if (used[j]) {
                        rowPotential[rowOfColumn[j]] += delta;
                        columnPotential[j] -= delta;
                    } else {
                        slack[j] -= delta;
                    }
                }
                column = nextColumn;
            } while (rowOfColumn[column] !== 0);
            // Augment along the alternating path back to the virtual column 0.
            do {
                const previous = previousColumn[column];
                rowOfColumn[column] = rowOfColumn[previous];
                column = previous;
            } while (column !== 0);
        }
        const result = /** @type {number[]} */ (Array(rows)).fill(-1);
        for (let j = 1; j <= columns; j++) {
            if (rowOfColumn[j]) result[rowOfColumn[j] - 1] = j - 1;
        }
        return result;
    }

    /**
     * @param {PlanNode} rootA
     * @param {PlanNode} rootB
     * @param {PlanDiffOptions} options
     * @returns {PlanDiffResult}
     */
    function diff(rootA, rootB, options) {
        /** @type {Map<string, number>} */
        const payloads = new Map();
        /** @type {Map<string, number>} */
        const shapes = new Map();
        const a = index(rootA, payloads, shapes);
        const b = index(rootB, payloads, shapes);
        // The current one-to-one correspondence, kept in both directions.
        const bOfA = new Int32Array(a.nodes.length).fill(UNMATCHED);
        const aOfB = new Int32Array(b.nodes.length).fill(UNMATCHED);
        const locked = new Uint8Array(a.nodes.length);
        /** @type {PlanMatchReason[]} */
        const reasons = a.nodes.map(() => 'assignment');
        /** @type {PlanDiffStatistics} */
        const statistics = { work: 0, assignmentCells: 0, refined: 0, limited: false, cost: 0 };

        /** @returns {boolean} */
        function spend(work = 1) {
            if (statistics.work + work > MAX_WORK) {
                statistics.limited = true;
                return false;
            }
            statistics.work += work;
            return true;
        }

        /**
         * @param {number} i
         * @param {number} j
         * @param {PlanMatchReason} reason
         */
        function pair(i, j, reason) {
            if (bOfA[i] !== UNMATCHED || aOfB[j] !== UNMATCHED) throw new Error('Conflicting diff correspondence');
            bOfA[i] = j;
            aOfB[j] = i;
            reasons[i] = reason;
        }

        if (options.sharedIdentity !== false) a.nodes.forEach((node, i) => {
            const j = b.byId.get(node.id);
            if (!node.generatedId && j !== undefined && !b.nodes[j].generatedId) {
                pair(i, j, 'id');
                locked[i] = 1;
            }
        });

        // Match intact subgraphs together so repeated copies are not scattered
        // across consumers. Fingerprints only select candidates; verify actual
        // ordered edges, a bijection, and compatibility with existing matches.
        const structuralSeen = new Uint8Array(a.nodes.length);

        /**
         * @param {number} startA
         * @param {number} startB
         * @param {boolean} budgeted
         * @returns {boolean}
         */
        function pairStructure(startA, startB, budgeted) {
            /** @type {Map<number, number>} */
            const forward = new Map();
            /** @type {Set<number>} */
            const reverse = new Set();
            /** @type {Array<[number, number]>} */
            const pending = [[startA, startB]];
            while (pending.length) {
                const [i, j] = /** @type {[number, number]} */ (pending.pop());
                if (budgeted && !spend()) return false;
                if (forward.has(i)) {
                    if (forward.get(i) !== j) return false;
                    continue;
                }
                const compatible = !reverse.has(j) &&
                    a.payload[i] === b.payload[j] &&
                    a.inputs[i].length === b.inputs[j].length &&
                    (bOfA[i] === UNMATCHED || bOfA[i] === j) &&
                    (aOfB[j] === UNMATCHED || aOfB[j] === i);
                if (!compatible) return false;
                forward.set(i, j);
                reverse.add(j);
                a.inputs[i].forEach((child, slot) => pending.push([child, b.inputs[j][slot]]));
            }
            for (const [i, j] of forward) {
                structuralSeen[i] = 1;
                if (bOfA[i] === UNMATCHED) pair(i, j, 'structure');
            }
            return true;
        }

        // Node substitution cost: operator change plus label token dissimilarity.
        const unaryCache = a.nodes.map(() => /** @type {Map<number, number>} */ (new Map()));

        /**
         * @param {number} i
         * @param {number} j
         * @returns {number}
         */
        function unary(i, j) {
            const cached = unaryCache[i].get(j);
            if (cached !== undefined) return cached;
            let value = a.nodes[i].op === b.nodes[j].op ? 0 : 170;
            if (a.nodes[i].l !== b.nodes[j].l) {
                const tokensA = a.tokens[i];
                const tokensB = b.tokens[j];
                let common = 0;
                for (const token of tokensA) if (tokensB.has(token)) common++;
                const union = Math.max(1, tokensA.size + tokensB.size - common);
                value += 24 + Math.round(56 * (1 - common / union));
            }
            unaryCache[i].set(j, value);
            return value;
        }

        /**
         * @param {DiffGraph} graph
         * @param {number} parent
         * @param {DiffEdge} edge
         * @param {number} target
         * @returns {boolean}
         */
        function hasInput(graph, parent, edge, target) {
            return graph.inputs[parent][edge.input] === target &&
                graph.edges[graph.outgoing[parent][edge.input]].label === edge.label;
        }

        /**
         * @param {number} edgeIndex
         * @returns {boolean}
         */
        function preserved(edgeIndex) {
            const edge = a.edges[edgeIndex];
            const from = bOfA[edge.from];
            const to = bOfA[edge.to];
            return from !== UNMATCHED && to !== UNMATCHED && hasInput(b, from, edge, to);
        }
        // Negative when pairing i with j is cheaper than leaving both unmatched,
        // counting edges to already-matched neighbors that the pair would keep.

        /**
         * @param {number} i
         * @param {number} j
         * @returns {number}
         */
        function assignmentCost(i, j) {
            let cost = unary(i, j) - 2 * NODE_COST;
            for (const edgeIndex of a.outgoing[i]) {
                if (!spend()) break;
                const edge = a.edges[edgeIndex];
                const child = bOfA[edge.to];
                if (child !== UNMATCHED && hasInput(b, j, edge, child)) cost -= 2 * EDGE_COST;
            }
            for (const edgeIndex of a.incoming[i]) {
                if (!spend()) break;
                const edge = a.edges[edgeIndex];
                const parent = bOfA[edge.from];
                if (parent !== UNMATCHED && hasInput(b, parent, edge, j)) cost -= 2 * EDGE_COST;
            }
            return cost;
        }

        const bShapes = buckets(b.shape);
        const bPayloads = buckets(b.payload);
        const bOps = buckets(b.nodes.map(node => node.op));

        /**
         * @param {number} i
         * @param {boolean} freeOnly
         * @returns {number[]}
         */
        function candidates(i, freeOnly) {
            /** @type {Set<number>} */
            const found = new Set();
            /** @param {number} j */
            function add(j) {
                if (j < 0) return;
                const current = aOfB[j];
                if (freeOnly && current !== UNMATCHED) return;
                if (current === UNMATCHED || !locked[current]) found.add(j);
            }
            /** @param {readonly number[] | undefined} bucket */
            function sample(bucket) {
                if (!bucket) return;
                // Sample around proportional traversal position, not just the
                // first entries of a repeated-operator bucket. Work is capped.
                // Offsets alternate around the middle: 0, -1, +1, -2, +2, ...
                const middle = Math.floor(i * bucket.length / a.nodes.length);
                for (let d = 0; d < CANDIDATES && d < bucket.length; d++) {
                    if (!spend()) return;
                    const offset = d % 2 ? -Math.ceil(d / 2) : d / 2;
                    add(bucket[(middle + offset + bucket.length) % bucket.length]);
                }
            }
            // Neighbors come before broad buckets so copies near anchors survive
            // candidate pruning even in large groups of identical operators.
            for (const edgeIndex of a.incoming[i]) {
                if (!spend() || found.size >= CANDIDATES) break;
                const edge = a.edges[edgeIndex];
                const parent = bOfA[edge.from];
                if (parent !== UNMATCHED) {
                    const children = b.inputs[parent];
                    if (edge.input < children.length) add(children[edge.input]);
                    sample(children);
                }
            }
            for (const child of a.inputs[i]) {
                if (!spend() || found.size >= CANDIDATES) break;
                const target = bOfA[child];
                if (target === UNMATCHED) continue;
                for (const edgeIndex of b.incoming[target]) {
                    if (!spend() || found.size >= CANDIDATES) break;
                    add(b.edges[edgeIndex].from);
                }
            }
            sample(bShapes.get(a.shape[i]));
            sample(bPayloads.get(a.payload[i]));
            sample(bOps.get(a.nodes[i].op));
            // A changed operator can still correspond through its input context;
            // roots also get a candidate even when both type and label changed.
            if (i === 0) add(0);
            return [...found]
                .map(j => ({ j, cost: assignmentCost(i, j) }))
                .sort((x, y) => x.cost - y.cost || x.j - y.j)
                .slice(0, CANDIDATES)
                .map(entry => entry.j);
        }

        /**
         * @param {readonly number[]} values
         * @param {Map<string | number, number[]>} peers
         * @param {PlanMatchReason} reason
         */
        function seedUnique(values, peers, reason) {
            for (const [value, groupA] of buckets(values)) {
                const groupB = peers.get(value);
                if (groupA.length !== 1 || groupB?.length !== 1) continue;
                if (bOfA[groupA[0]] === UNMATCHED && aOfB[groupB[0]] === UNMATCHED) {
                    pair(groupA[0], groupB[0], reason);
                }
            }
        }
        function seedSubgraphs() {
            for (let i = 0; i < bOfA.length && !statistics.limited; i++) {
                if (structuralSeen[i]) continue;
                if (bOfA[i] !== UNMATCHED) {
                    if (a.shape[i] === b.shape[bOfA[i]]) pairStructure(i, bOfA[i], true);
                    continue;
                }
                if (!bShapes.has(a.shape[i])) continue;
                for (const j of candidates(i, true)) {
                    if (a.shape[i] === b.shape[j] && pairStructure(i, j, true)) break;
                }
            }
        }
        // Extend matches downward: same-slot inputs of matched parents with equal content.
        function seedContext() {
            const pending = a.nodes.flatMap((_, i) => bOfA[i] === UNMATCHED ? [] : [i]);
            for (let head = 0; head < pending.length; head++) {
                const i = pending[head];
                const j = bOfA[i];
                const slots = Math.min(a.inputs[i].length, b.inputs[j].length);
                for (let slot = 0; slot < slots; slot++) {
                    if (!spend()) return;
                    const childA = a.inputs[i][slot];
                    const childB = b.inputs[j][slot];
                    if (bOfA[childA] === UNMATCHED && aOfB[childB] === UNMATCHED &&
                        a.payload[childA] === b.payload[childB]) {
                        pair(childA, childB, 'content');
                        pending.push(childA);
                    }
                }
            }
        }

        // Partition unmatched nodes into connected candidate regions, then solve
        // each small region exactly and each large one greedily.
        function matchRegions() {
            /** @type {Map<number, number[]>} */
            const choicesOfA = new Map();
            /** @type {Map<number, number[]>} */
            const choosersOfB = new Map();
            for (let i = 0; i < bOfA.length && !statistics.limited; i++) {
                if (bOfA[i] !== UNMATCHED) continue;
                const choices = candidates(i, true);
                choicesOfA.set(i, choices);
                for (const j of choices) {
                    const choosers = choosersOfB.get(j);
                    if (choosers) choosers.push(i);
                    else choosersOfB.set(j, [i]);
                }
            }
            /** @type {Set<number>} */
            const visited = new Set();
            for (const start of choicesOfA.keys()) {
                if (visited.has(start) || statistics.limited) continue;
                const regionA = [start];
                /** @type {Set<number>} */
                const regionB = new Set();
                visited.add(start);
                for (let head = 0; head < regionA.length; head++) {
                    for (const j of choicesOfA.get(regionA[head]) ?? []) {
                        if (regionB.has(j)) continue;
                        regionB.add(j);
                        for (const i of choosersOfB.get(j) ?? []) {
                            if (visited.has(i)) continue;
                            visited.add(i);
                            regionA.push(i);
                        }
                    }
                }
                if (!regionB.size) continue;
                if (regionA.length > REGION || regionB.size > REGION) {
                    // Sparse deterministic fallback; never allocate a global
                    // quadratic matrix for a large repetitive region.
                    const choices = regionA.flatMap(i =>
                        (choicesOfA.get(i) ?? []).map(j => ({ i, j, cost: assignmentCost(i, j) })));
                    choices.sort((x, y) => x.cost - y.cost || x.i - y.i || x.j - y.j);
                    for (const choice of choices) {
                        if (choice.cost < 0 && bOfA[choice.i] === UNMATCHED && aOfB[choice.j] === UNMATCHED) {
                            pair(choice.i, choice.j, 'assignment');
                        }
                    }
                    continue;
                }
                const columns = [...regionB];
                const rows = regionA.length;
                if (!spend(rows * rows * (columns.length + rows))) break;
                statistics.assignmentCells += rows * (columns.length + rows);
                // Ineligible real columns cost 1e6; each row's dummy columns cost 0.
                const costs = regionA.map(i => {
                    const eligible = new Set(choicesOfA.get(i));
                    return [
                        ...columns.map(j => eligible.has(j) ? assignmentCost(i, j) : 1000000),
                        ...regionA.map(() => 0)
                    ];
                });
                assign(costs).forEach((column, row) => {
                    if (column < columns.length && costs[row][column] < 0) {
                        pair(regionA[row], columns[column], 'assignment');
                    }
                });
            }
        }

        // Local search: try moving each unlocked node to a candidate (swapping
        // with that candidate's current partner) or to unmatched, keeping only
        // changes that lower the node and incident-edge cost.
        function refine() {
            for (let pass = 0; pass < 3; pass++) {
                let improved = false;
                for (let i = 0; i < bOfA.length && !statistics.limited; i++) {
                    if (locked[i]) continue;
                    for (const j of [...candidates(i, false), UNMATCHED]) {
                        const old = bOfA[i];
                        const other = j === UNMATCHED ? UNMATCHED : aOfB[j];
                        if (j === old || (other !== UNMATCHED && locked[other])) continue;
                        const affected = other === UNMATCHED ? [i] : [i, other];
                        const visits = affected.reduce(
                            (sum, node) => sum + a.incoming[node].length + a.outgoing[node].length, 0);
                        if (!spend(3 * visits + 2 * affected.length)) return;
                        /** @type {Set<number>} */
                        const edgeIndexes = new Set();
                        for (const node of affected) {
                            for (const edgeIndex of a.incoming[node]) edgeIndexes.add(edgeIndex);
                            for (const edgeIndex of a.outgoing[node]) edgeIndexes.add(edgeIndex);
                        }
                        /** @returns {number} */
                        function localCost() {
                            let cost = 0;
                            for (const node of affected) {
                                if (bOfA[node] !== UNMATCHED) cost += unary(node, bOfA[node]) - 2 * NODE_COST;
                            }
                            for (const edgeIndex of edgeIndexes) {
                                if (preserved(edgeIndex)) cost -= 2 * EDGE_COST;
                            }
                            return cost;
                        }
                        const before = localCost();
                        bOfA[i] = j;
                        if (other !== UNMATCHED) bOfA[other] = old;
                        const after = localCost();
                        if (after < before) {
                            if (old !== UNMATCHED) aOfB[old] = other;
                            if (j !== UNMATCHED) aOfB[j] = i;
                            reasons[i] = 'refined';
                            if (other !== UNMATCHED) reasons[other] = 'refined';
                            statistics.refined++;
                            improved = true;
                        } else {
                            bOfA[i] = old;
                            if (other !== UNMATCHED) bOfA[other] = j;
                        }
                    }
                }
                if (!improved) break;
            }
        }

        const identical = a.nodes.length === b.nodes.length && a.edges.length === b.edges.length &&
            pairStructure(0, 0, false);
        if (!identical) {
            seedUnique(a.shape, bShapes, 'structure');
            seedUnique(a.payload, bPayloads, 'content');
            seedContext();
            seedSubgraphs();
            for (let pass = 0; pass < 3 && !statistics.limited; pass++) matchRegions();
            refine();
        }

        /** @type {PlanDiffMatch[]} */
        const matches = [];
        const matchIdsA = new Int32Array(bOfA.length).fill(-1);
        const matchIdsB = new Int32Array(aOfB.length).fill(-1);
        for (let i = 0; i < bOfA.length; i++) {
            const j = bOfA[i];
            if (j === UNMATCHED) continue;
            matchIdsA[i] = matches.length;
            matchIdsB[j] = matches.length;
            matches.push({ a: a.nodes[i].id, b: b.nodes[j].id, reason: reasons[i] });
        }
        // Objective accounting includes every ordered edge, including parallel
        // uses. IDs are not part of the cost; they constrain the mapping above.
        statistics.cost = NODE_COST * (a.nodes.length + b.nodes.length) +
            EDGE_COST * (a.edges.length + b.edges.length);
        for (let i = 0; i < bOfA.length; i++) {
            if (bOfA[i] !== UNMATCHED) statistics.cost += unary(i, bOfA[i]) - 2 * NODE_COST;
        }
        for (let edgeIndex = 0; edgeIndex < a.edges.length; edgeIndex++) {
            if (preserved(edgeIndex)) statistics.cost -= 2 * EDGE_COST;
        }

        const fields = [...new Set(options.compareFields)].sort();

        /**
         * @param {PlanNode} left
         * @param {PlanNode} right
         * @returns {PlanDiffFieldChanges | null}
         */
        function fieldChanges(left, right) {
            const valuesA = new Map(left.a.map(field => [/** @type {string} */ (field.key), field.value]));
            const valuesB = new Map(right.a.map(field => [/** @type {string} */ (field.key), field.value]));
            /** @type {Map<string, PlanDiffFieldChange>} */
            const changed = new Map();
            for (const key of fields) {
                if (valuesA.has(key) === valuesB.has(key) && valuesA.get(key) === valuesB.get(key)) continue;
                changed.set(key, {
                    a: valuesA.get(key) ?? '',
                    b: valuesB.get(key) ?? '',
                    presentA: valuesA.has(key),
                    presentB: valuesB.has(key)
                });
            }
            return changed.size ? changed : null;
        }

        /**
         * @param {DiffGraph} own
         * @param {DiffGraph} other
         * @param {Int32Array} mapping
         * @param {Int32Array} matchIds
         * @param {PlanDiffSide} which
         * @returns {PlanDiffSideResult}
         */
        function side(
            own, other, mapping, matchIds, which
        ) {
            const unmatchedStatus = which === 'a' ? 'removed' : 'added';
            /** @type {Map<PlanNodeId, PlanDiffNodeChange>} */
            const nodes = new Map();
            /** @type {Map<PlanNodeId, PlanDiffEdgeStatus[]>} */
            const edges = new Map();
            own.nodes.forEach((node, i) => {
                const j = mapping[i];
                const peer = j === UNMATCHED ? null : other.nodes[j];
                /** @type {PlanDiffFieldChanges | null} */
                let changes = null;
                if (peer !== null) changes = which === 'a' ? fieldChanges(node, peer) : fieldChanges(peer, node);
                const inputChanges = own.inputs[i].map(/** @returns {PlanDiffEdgeStatus} */ (child, slot) => {
                    const kept = j !== UNMATCHED && mapping[child] !== UNMATCHED &&
                        hasInput(other, j, own.edges[own.outgoing[i][slot]], mapping[child]);
                    return kept ? 'same' : unmatchedStatus;
                });
                edges.set(node.id, inputChanges);
                const changed = peer !== null && (
                    node.op !== peer.op || node.l !== peer.l || changes !== null ||
                    own.inputs[i].length !== other.inputs[j].length ||
                    inputChanges.some(status => status !== 'same'));
                // A node with at most one consumer on each side moved if that
                // consumer, displayed input slot, or original argument differs.
                let moved = false;
                if (peer !== null && own.incoming[i].length <= 1 && other.incoming[j].length <= 1) {
                    const fromIndex = own.incoming[i].at(0);
                    const toIndex = other.incoming[j].at(0);
                    const from = fromIndex === undefined ? undefined : own.edges[fromIndex];
                    const to = toIndex === undefined ? undefined : other.edges[toIndex];
                    if (from === undefined) moved = to !== undefined;
                    else moved = to === undefined || mapping[from.from] !== to.from ||
                        from.input !== to.input || from.label !== to.label;
                }
                /** @type {PlanDiffStatus} */
                let status = 'same';
                if (peer === null) status = unmatchedStatus;
                else if (changed) status = 'modified';
                nodes.set(node.id, {
                    status,
                    moved,
                    match: matchIds[i] === -1 ? null : matchIds[i],
                    otherLabel: peer?.l ?? '',
                    fieldChanges: changes
                });
            });
            return { tree: own.tree, nodes, edges };
        }
        return {
            a: side(a, b, bOfA, matchIdsA, 'a'),
            b: side(b, a, aOfB, matchIdsB, 'b'),
            matches,
            statistics
        };
    }
    return { diff, withinNodeCountLimit, withinNodeCountLimits };
}

const PlanDiff = createPlanDiffModule();
export { PlanDiff, createPlanDiffModule };
