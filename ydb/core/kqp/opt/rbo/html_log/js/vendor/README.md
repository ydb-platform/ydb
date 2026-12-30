# Viewer dependencies

The native build reads these files directly. The CLI uses the same files
for offline reports. Both check embedded assets against [sha256.json](sha256.json).
Update a digest only after reviewing the corresponding file.

## Plan layout

[Dagre and Graphlib](graph_layout_NOTICE.md) ship together. To inspect
the changes, apply [large-plans.patch](dagre/large-plans.patch) to
the Dagre 0.8.5 browser distribution.

    patch dist/dagre.js < large-plans.patch

The notice records both source hashes. The local bundle preserves copyright
comments, uses esbuild 0.25.12 with minification targeting ES2022 and wraps
the CommonJS export in a private factory named `createDagre`.
The main thread and layout worker use the same factory.

## Join hypergraphs

`tombolo/index.mjs` packages only the `layout` export of Tombolo Compact
from `compact/index.mjs` at revision
`3686498d81fb68f7cc0488d3a3c9ed5d5154810f`. Its [interface](tombolo/index.d.mts)
describes the geometry the viewer uses. To update the library, bundle
an entry that re-exports `layout` with esbuild 0.25.12, an IIFE named
`compact`, minification and the ES2022 target. Expose that function with
`const { layout } = compact;` and `export { layout };`.
The viewer owns SVG rendering and interaction in [10_info_hypergraph.js](../10_info_hypergraph.js).

## Payload decoding

The decoder uses brotli-dec-wasm 2.3.0 under the [MIT license](brotli_dec_wasm/LICENSE-MIT).
The local loader takes embedded bytes, limits the decompressed size and
checks for incomplete streams and trailing data. Where WebAssembly is
unavailable, the same loader accepts a JavaScript implementation made
from the same Wasm file using Binaryen 108.

    wasm2js brotli_dec_wasm_bg.wasm -O3 --emscripten --all-features

The portable file exposes the generated instantiate function as
`instantiatePortableBrotli` in a private wrapper, minified for ES2022.

## Fonts

Geist Sans and Mono 1.7.1 ship as WOFF2. See the copyright and SIL Open Font
License link at the top of [trace_view.css](../trace_view.css).
