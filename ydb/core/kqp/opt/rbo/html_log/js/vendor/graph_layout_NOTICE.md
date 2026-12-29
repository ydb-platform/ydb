# Graph Layout Vendor Files

The trace viewer vendors Dagre 0.8.5 for plan and info-panel graph layout.

- `dagre` 0.8.5: `runtime/js/vendor/dagre/dagre.js`
- Graphlib 2.1.8 is already embedded and exported as `dagre.graphlib` by that
  browser bundle; it is not bundled a second time.

The source retains the upstream license comment, and the release includes both
Dagre and Graphlib license files. The build checks SHA-256 hashes in
`tools/build_trace_view.js` to catch accidental drift.

The upstream bundle SHA-256 is
`4ba4ce2b70f129af8afb5937db5766f62247c74d7e958dad4e075520cfe3d06d`.
Comments marked "Local performance patch" identify the local changes. Dagre
indexes layer membership in node order, skips border conflict scans on
borderless layers and reuses the unchanged adjacency lists during ranking.
For large graphs, the tight-tree ranker caches edge endpoints and tracks
tree membership in a byte array. A caller can cap expansion after ranking
and before dummy nodes are allocated. Cycle detection, longest-path ranking
and initial layer ordering use explicit stacks to preserve traversal order
for deep plans and their dummy chains in browser workers.
Flat layers use weighted neighbor lists for the same barycenter sort, skip
empty subgraph constraints, and reuse the normalized graph for positioning.
Single-edge dummy chains avoid redundant reductions and sorts. With the
upper-left or lower-left alignment selected on large graphs, Dagre usually
computes just that alignment. An optional `alignroot` vertex favors an
alignment with a nearby first branch, skipping single-child wrappers.
If a long dummy chain isolates that
vertex, large graphs try one mirrored sweep and smaller graphs choose from
the four alignments Dagre already computes. A single real branch beside
dummy lanes stays close to the root when possible. For trees and smaller
DAGs, the same option reuses these four candidates if the balanced layout
isolates a branch or contains long horizontal runs. Candidate selection
limits total width and prioritizes a visible first branch.
An optional asynchronous pause hook lets restricted
previews yield between phases and ordering sweeps. Without this hook the
layout call stays synchronous. Graphlib uses native own-key lookups and
enumeration for its flat maps.
