# Native imports for WASM UDFs

A trusted shared library can provide numeric WASM imports. The guest uses
Bridge handles for SQL values. Only the guest converts handles to and from
numbers or offsets in linear memory.

## Trust and installation

A native library runs in the database process with its privileges. Only install
reviewed code for the node platform. Anyone able to run guest code with access
to a provider can call its declared functions with arbitrary arguments. Validate
all inputs in the library. Function signatures in the native manifest are trusted
because dynamic linking cannot verify a C function's signature.

Native imports require an explicit opt-in on each serving node. The
`EnableWasmNativeHostImports` setting defaults to `false`, including on nodes
that already support both WASM and native MiniKQL plugins. When disabled,
the loader skips stored host libraries and their WASM consumers. The UDF RPC
rejects uploads with nonempty `required_native_modules` with `PRECONDITION_FAILED`.
Ordinary WASM modules and native MiniKQL plugins keep their existing settings.

Enable the WASM compile controller before creating the test database.
For an existing database, verify that its controller tablet has been provisioned.
Without it the uploaded guest cannot be compiled.

Example configuration for a dedicated test cluster

```yaml
feature_flags:
  enable_wasm_compile_controller: true
udf_store_config:
  enabled: true
  enable_wasm_udf: true
  enable_unsafe_native_udf: true
  unsafe_native_udf_dir: /var/lib/ydb/udfs
  enable_wasm_native_host_imports: true
```

Restrict write access to the metadata, KV volume and local directory. The
public UDF RPC continues to reject native uploads even with imports enabled.

For a local test, build the test uploader, KV volume tool, native examples
and experimental YDB CLI. Run these commands from the UDF Store functional
test directory with `ENDPOINT`, `DATABASE` and `YDB_KV_VOLUME_TOOL_PATH`
set for the test cluster.

```sh
upload_udf/upload_udf --endpoint "$ENDPOINT" --database "$DATABASE" \
  --type NATIVE_UNSAFE --udf-file examples/native_math/libnative_math_host.so \
  --manifest examples/native_math/manifest.json
ydb -e "$ENDPOINT" -d "$DATABASE" experimental udf upload \
  --file data/wasm/with_native_host.wat --manifest data/wasm/with_native_host_manifest.json
ydb -e "$ENDPOINT" -d "$DATABASE" sql -s 'SELECT WithNativeHost::udf_add(20l, 10l)'
```

Uploads propagate asynchronously. After compilation and metadata refresh the
query returns 30. The native body uses KV with a `NATIVE_UNSAFE` metadata row.
The manifest distinguishes a host provider from a MiniKQL plugin.

## ABI

```json
{
  "module_name": "native_math", "module_kind": "native", "module_type": "library",
  "host_exports": [
    {"name": "host_add", "symbol": "native_add", "params": ["i64", "i64"], "results": ["i64"]}
  ]
}
```

The WASM module manifest adds `"required_native_modules": ["native_math"]`.
Provider names use up to 3969 ASCII letters, digits or underscores.
The names `env` and `wasi_snapshot_preview1` are reserved.
The corresponding WAT import is
`(import "native_math" "host_add" (func $add (param i64 i64) (result i64)))`.
Each import must match the declared signature. Guests can call native imports
directly. The linker rejects re-exports and references to imported native
functions in globals, element segments and code. Supported types are `i32`,
`i64`, `f32` and `f64`, with zero or one result. A missing `symbol` defaults
to the export name. The first parameter of each C function is WAVM's implicit
`ContextRuntimeData*`. Omit it from the manifest.

See [the header](abi/native_host_abi.h) for the optional memory callback.
The [HTTP example](../../../tests/functional/udf_store/examples/native_http/native_http.cpp)
uses it to read and write checked ranges. It serves `mock://ok` offline and
only contacts localhost when the operator sets `YDB_TEST_NATIVE_HTTP_PORT`.
The example runs synchronously on the calling thread.

## Replacement and deletion

The test uploader validates the native manifest before writing to KV.
Each upload writes the binary under a fresh `host/<uid>` key and then
publishes that UID in the metadata row. Concurrent replacements and failed
metadata writes leave earlier binaries intact. Re-upload providers installed
with the earlier `<name>/host` prototype before using this version.
The test uploader leaves unreferenced KV bodies after replacement, deletion
or a failed publication. Reclaim them only after readers of old snapshots
have finished. Symbol resolution still happens on each node at load time.

The node verifies the size and MD5 of each download and opens a unique file
per generation. On Unix the loader unlinks the file as soon as the library
is mapped. The node compiles the native wrappers once for each generation
and instantiates them separately in each compartment. The catalog resolves
the guest and its native imports together when creating a query compartment.
A metadata change retires the previous generation. New acquisitions fail
while a required provider is missing. Once the replacement loads, new
compartments use it without recompiling the guest.
Existing compartments and their clones keep their original code until the
last owner releases it. The loader then closes the library.
Native providers bypass the MiniKQL plugin registry. Ordinary MiniKQL plugins
retain their existing lifetime rules.
