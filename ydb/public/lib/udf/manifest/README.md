# UDF manifest

`NYdb::NUdfManifest::Parse` validates the common JSON contract without depending
on server code. Every manifest requires nonempty string `module_name`,
`module_type` (`module` or `library`) and `module_kind` (`wasm` or `native`).
Classification values are case-sensitive. The public upload API accepts WASM only. The trusted
`NATIVE_UNSAFE` loader can also read a [native host library manifest](../../../../services/udf_store/wasm/native_host.md).

WASM modules and libraries may specify `module_extension`: `wasm` (default),
`wat` or `wast`. The manifest determines the format, not the local filename.
`functions`, `objects`, `required_libraries`, `required_native_modules`,
`service_methods` and `service_abi_version` apply only
to WASM modules. The runtime uses Bridge ABI and rejects `calling_convention`.
Only native libraries can declare `host_exports`. Inapplicable fields are rejected even when empty.

The runtime WASM parser additionally validates callable declarations. The library
compiler reads the saved manifest and verifies its name and classification.
Library manifests are stored in `modules.manifest`, just like module manifests.

Minimal binary library manifest:

```json
{"module_name":"sdk","module_type":"library","module_kind":"wasm"}
```

The test uploader accepts the manifest for both WASM modules and libraries:

```sh
upload_udf --endpoint grpc://localhost:31011 --database /Root/test \
  --type WASM --kind library --udf-file libwasm-sdk.so --manifest manifest.json
```

This development schema replaces the old manifests directly. Recreate test
databases and reload the updated fixtures; no data migration is included.

The shared `service_manifest` library validates service method schemas and limits.
UDF Store accepts service-only and mixed synchronous/service WASM modules.
