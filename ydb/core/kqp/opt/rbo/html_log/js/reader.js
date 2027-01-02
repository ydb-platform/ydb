import { TRACE_LIMITS, TraceModel, decodeTracePayloadEnvelope } from './01_trace_data.js';
import { TraceDocuments } from './01_trace_document.js';
import { TracePayloads } from './01_trace_decode_repository.js';
import { validateTracePayload } from './01_trace_decode.js';
import { comparableGraphs, compareInfoGraphs } from './04_graph_changes.js';
import { compactFigure } from './10_info_hypergraph.js';
import { PlanDiff } from './04_plan_diff.js';
import { diffChangeStops } from './04_plan_changes.js';

// The CLI runs this entry in an isolated context with a native Brotli decoder.
// Keep it independent of the browser host and the DOM.
export {
    TRACE_LIMITS, TraceModel, TraceDocuments, TracePayloads, PlanDiff, diffChangeStops,
    comparableGraphs, compareInfoGraphs, compactFigure, decodeTracePayloadEnvelope, validateTracePayload
};
