# Experimental FQ WASM service integration

This directory contains service-independent native HTTP/gRPC clients and an
analytical FQ/DQ output transform. Concrete adapters live in `ydb/udfs/wasm`:
`profile` owns its JSON/protobuf contracts and decoding; `echo` is a second
module with different input/output schemas and two methods. Adding a module
does not require modifying this transform or the coroutine runtime.

## Registration and SQL

`ydbd` obtains service modules from the existing UDF Store. Enable the Store's
WASM loading and compile controller, upload the module and manifest through the
existing UDF API, and enable `WasmServices`. Its default `ModuleSource` is
`UDF_STORE`; this mode accepts no local paths. The common manifest parser accepts
service-only modules and mixed synchronous/service modules. Only synchronous
functions enter the ordinary UDF function registry; service contracts and compiled
bytecode are published in the existing module catalog.

Enable Store loading on each node that prepares or executes FQ queries.
FQ resolves module/method schemas from the current node catalog for each query. A
single generic service transform factory is registered at startup, including
when the catalog is empty. Each new transform acquires the currently loaded
module and libraries by name. It does not download or compile on the user pool.
Modules may therefore arrive or be replaced after server startup.

There is no service-specific version pinning, retained-version store, or
synchronization between preparation and transform creation. An existing
compartment keeps its loaded code; new transforms, restarted queries and different
workers may use a newer module. A missing module or incompatible method/schema
fails normally before network dispatch. ABI and framing checks remain mandatory.

To load modules from local files, explicitly set `ModuleSource: LOCAL_FILES`
and install the matching files on each compiling/executing node. The manifest
extends the common WASM fields with `service_methods`, as documented in
`ydb/udfs/wasm/sdk/services/README.md`. The author-owned manifest supplies schemas;
the build generates guest dispatch constants, not a separate runtime manifest.
Query preparation and execution share the local manifests and compiled modules
loaded during registration. Restart the node to update them.
Both sources use the same compartment, async runtime, HTTP/gRPC transport,
credentials, user pool, limits, deadline and cancellation paths.

Service compartments do not load native providers. FQ rejects a nonempty
`required_native_modules` list for both service-only and mixed modules.
In Store mode FQ checks the selected module during query preparation and
checks it again when the transform loads it, in case the catalog changed.
Other entries in the catalog remain usable. In local mode FQ checks each
configured manifest before compilation.

This example selects local modules (omit `Modules` and `ModuleSource` to use Store):

```protobuf
WasmServices {
  Enabled: true
  ModuleSource: LOCAL_FILES
  Modules {
    ModulePath: "/absolute/path/profile.wasm"
    ManifestPath: "/absolute/path/profile/manifest.json"
  }
  Modules {
    ModulePath: "/absolute/path/echo.wasm"
    ManifestPath: "/absolute/path/echo/manifest.json"
  }
  MaxBatchRows: 2
  MaxBatchBytes: 32768
  MaxBufferedRows: 65536
  MaxBufferedBytes: 67108864
  MaxTransportOperations: 1024
  MaxTransportBytes: 268435456
  CallTimeoutMs: 30000
  CpuBudgetMs: 500
}
```

`CpuBudgetMs` limits guest CPU time per invocation (one batch), accumulated
across resumes. Each guest entry also has an elapsed-time deadline equal to
the remaining CPU budget, capped by the call deadline. A descheduled worker can
hit that deadline even if it used less CPU. Waiting for network I/O between
guest entries does not consume the CPU budget.
Omitting the setting or setting it to zero keeps the runtime default of 100 ms.
Large responses may need more CPU time for decoding even within `MaxBatchBytes`.
The separate `CallTimeoutMs` deadline includes network waits.

During type annotation, including FQ `VALIDATE`, both `INPUT_TYPE` and
`OUTPUT_TYPE` must match the resolved service method by field name and
primitive type. Field order may differ. The worker repeats the check at
transform creation to handle replacements in UDF Store.

Service graphs use the sync DQ compute actor to wire the output transform,
even if the configured default is async. HTTP and gRPC waits remain asynchronous.
The transform reuses one argument buffer and keeps at most one deadline wakeup
scheduled. Connection metadata has a separate 32 KiB limit and counts toward
transport reservations. Invalid input fields fail with `BAD_REQUEST` so the
default FQ retry policy does not replay the query.

Enable `EXTERNAL_SERVICE` in the existing control-plane storage connection-type
allowlist (`AvailableConnection`). Create connections through the ordinary FQ
`CreateConnection` API; no endpoint or credentials belong in `WasmServices`:

```protobuf
content {
  name: "profiles_http"
  acl { visibility: PRIVATE }
  setting {
    external_service {
      protocol: HTTP
      endpoint: "https://profiles.example.test"
      auth { token { token: "host-owned-token" } }
      headers { key: "Content-Type" value: "application/json" }
      // Optional PEM trust roots, not a path to a file on the FQ server.
      ca_certificate: "-----BEGIN CERTIFICATE-----\n...\n-----END CERTIFICATE-----\n"
    }
  }
}
```

For gRPC use `protocol: GRPC` and `endpoint: "host:port"`; WASM supplies
`/package.Service/Method` per call. TLS is the default; plaintext requires
`insecure: true` for either protocol. For HTTP the URL scheme must match this
flag. TLS verification cannot be disabled. `auth.none`, `auth.token` and
`auth.current_iam` are supported; service-account auth is explicitly rejected
until asynchronous initial token acquisition is integrated. Authorization is
derived from `auth`, never a user-supplied header override. Extra headers are
sensitive and, like bearer tokens, omitted from public connection responses.

`ModulePath` is retained as a single-module configuration shorthand: it requires
an adjacent `<ModulePath>.manifest.json`. Do not combine it with `Modules`.
Rebuild old modules: service row ABI version 2 derives dispatch IDs from method
names instead of manual manifest IDs. Version 1 manifests/requests are rejected.
The underlying async ABI is unchanged. Profile's SQL spelling is preserved.

```sql
$input = SELECT 42ul AS id UNION ALL SELECT 43ul AS id;
$profiles = PROCESS $input USING EXTERNAL FUNCTION('WASM_PROFILE', 'Profile')
    WITH CONNECTION='profiles_http',
         INPUT_TYPE=Struct<id:Uint64>,
         OUTPUT_TYPE=Struct<id:Uint64,name:Utf8,score:Uint32>;
SELECT id, name, score FROM $profiles;
```

For another module, select its manifest name/method and declared schemas, e.g.
`EXTERNAL FUNCTION('Echo', 'Echo')`; see `ydb/udfs/wasm/echo/query.sql`.
Unknown modules/methods/connections, mismatched row schemas and invalid manifests
fail registration/query resolution before network dispatch.
Execution byte/batch limits are checked for the selected method, so an unused
method with a larger declared row does not disable unrelated modules.

## Ownership, Batching and Limits

Each transform owns a compartment, async runtime and native transport. All
guest entries happen on its actor mailbox; native completions only wake it.
Pending I/O frees the calling thread. Query teardown requests cancellation;
the shared executor retains physical native I/O until cleanup completes. Endpoint authorities, PEM roots and credentials stay on the
host; plans contain module/method/connection identities and guests receive only a
binding index, protocol and bounded row bytes.

The gateway resolves connection names only against the query's FQ connection
snapshot, selected by existing scope/visibility rules. Private/public name
priority is unchanged. Only connections referenced by output transforms are
sent to compute actors through the existing private `SecureParams` channel;
credentials are not added to saved graphs, public AST/plans or guest buffers.
Modifying a connection affects subsequently submitted queries, not an already
running query's snapshot. Streaming connections remain disabled for this type.

`MaxBatchRows` zero/one selects scalar mode; 2..64 requests batching. Selected
methods must declare batch support. Cardinality is capped by the method limit,
its maximum input/output row sizes and `MaxBatchBytes` (default 32768, hard cap
32768). The byte limit must fit a request/result header plus one declared row.
For Profile the minimum remains 304 bytes. No timer waits for a full batch;
DQ partitioning/input delivery can produce smaller batches, including one row.

The module owns network payload construction, decoding, domain validation and
correlation. The host validates version, exact cardinality, all field bounds,
UTF-8, booleans and complete result framing before publishing any batch row.
There is one active batch per transform. Deadlines/cancellation cover the
whole call; errors fail execution without publishing partial batch results.
The existing FQ retry policy can restart the whole query and repeat external
calls; a restarted transform acquires the current Store module. Transport itself
does not retry RPCs.
Backpressure retains results and prevents further dispatch. Output row order
follows the module contract; overall SQL order still requires `ORDER BY`.

Buffered input, active rows and undelivered results count toward row quotas.
`MaxBufferedBytes` conservatively reserves the larger declared input/output
row size for each queued row (default 64 MiB). These are serialized-buffer
reservations, not an RSS limit for containers or curl/gRPC/TLS internals.
Native transport additionally reserves request/response copies and releases
leases only after physical request handles/buffers are destroyed.

All transforms registered on the FQ node share one transport executor actor on
`appData->UserPoolId`. HTTP socket readiness wakes this actor through one shared
OS socket waiter per executor. That waiter's thread only publishes notifications;
`curl_multi_socket_action`, request preparation and response processing run on
the user pool. gRPC uses an executor-owned completion queue with one shared
waiter. Completion tags likewise only publish results
and wake the actor. They do not resume WASM or process responses on the native
waiter/callback thread. No transform creates its own transport thread. The gRPC
queue outlives its channels, so releasing the last transport from a completion
tag cannot shut down and join the thread executing that tag.

The executor processes at most 32 ready sessions per turn before yielding. It
does not periodically scan pending requests. One-shot timers cover concrete
request deadlines, libcurl timeouts and native timer operations. Pending I/O leaves the user-pool
thread available for other work. Response processing and owner notifications
remain on the user pool.

`MaxTransportOperations` and `MaxTransportBytes` default to 1024 operations and
256 MiB of conservative buffer reservations across these transports. Individual
transports also retain limits of 128 operations and 64 MiB. Both sets of limits
must admit a request; exhaustion returns `ResourceLimit` immediately. Pending
timers and operations still undergoing cancellation consume credits. Reservations
are released after native buffers and handles have been destroyed. These are
separate from `MaxBufferedBytes` and WASM memory and are not a process RSS limit.
Final actor-system teardown closes the executor, cancels requests and joins the
shared socket waiter after user workers have stopped. It then shuts down and
drains the shared gRPC completion queue before joining its waiter. Tags keep
requests and reservations alive through physical completion. Ordinary query
cancellation does not join either waiter or block the user pool on network cleanup.
A deterministic shutdown regression holds native completion until it is the
last transport owner, then verifies safe destruction and release of credits;
with the old channel-owned callback queue it aborts on a self-join.

Bindings are immutable, trusted, already-resolved inputs from native code.
The guest supplies a binding index, opaque request bytes and the HTTP method/path
or gRPC method. Endpoint authority, credentials and TLS remain host-owned. HTTP
checks TLS certificates/hostnames, optionally accepts PEM trust roots from the
connection entity, disables
redirects and ambient proxies, and bounds decoded response bodies. gRPC uses
the guest's method path, injected channel credentials and native metadata.
There are no application retries; gRPC retries are disabled on the channel.
HTTP calls force a fresh connection and close it after completion. This avoids
libcurl's automatic replay on a reused connection when the server consumes a
request but disconnects before sending any response. An ambiguous disconnect
is returned as an error, including for POST/PATCH/DELETE with or without a body.
The tradeoff is connection setup and, for HTTPS, a TLS handshake on each call;
HTTP pooling must not be restored without preserving this replay policy.
This does not provide exactly-once execution: a failed call may already have
changed the remote service. Caller retries still require service idempotency.
Configured empty HTTP header values are sent as present, empty fields.
HTTP status and gRPC status codes accompany opaque response bytes. Network
errors are ordinary operation failures, not traps or compartment poisoning.
The private wire-v3 response envelope classifies transport, TLS, authentication,
deadline, cancellation, HTTP/gRPC status and resource-limit failures using enum
and numeric codes only; it does not return backend error strings.
Plaintext requires explicit `insecure: true`. Diagnostics contain fixed text
and numeric error classes, never service payloads, endpoints or credentials.
The production HTTP gateway choice remains open; this prototype uses curl
without changing shared HTTP APIs.

## Verification and Remaining Gates

```bash
./ya make --build relwithdebinfo -tA ydb/core/fq/libs/wasm_services/ut
./ya make --build relwithdebinfo -tA ydb/tests/fq/wasm_services \
    --test-env=YDB_DRIVER_BINARY=/absolute/path/to/installation/ydbd
```

Tests start isolated FQ nodes and local HTTP/gRPC mocks. They leave the normal
installation's config/storage unchanged. The installed binary must point to
the current build. Example-module build/regeneration commands are documented
in `ydb/udfs/wasm/profile/README.md` and `ydb/udfs/wasm/echo/README.md`.

This remains opt-in analytical FQ/DQ v1, not KQP/YQv2, synchronous robust UDF
calls or the production WASM object ABI. Streaming/checkpoints, nested/optional
row types, Arrow, parallel batches, automatic retries and replay guarantees
are not implemented. Service-account credentials/refresh, connection-aware pooling and production
tenant resource accounting
remain separate gates. Arbitrary service endpoints need an operator-controlled
egress policy before enabling this on shared production tenants. This does not
add KQP external data sources or a network probe to the `TestConnection` API.

### Request routing and readiness

Connection endpoints are HTTP origins or gRPC host:port; they contain no request
method or application path. Wire v4 (with v3 request compatibility) carries the guest's HTTP method/path or gRPC
method. Profile selects its single/batch routes inside WASM. Methods are syntax
checked, with no per-service method authorization list. Authorization belongs to
the connection identity and is independent of the route.

HTTP socket readiness and gRPC completion wake only the affected transport
session. Native tests hold HTTP/gRPC responses pending and
check that executor dispatches stop until readiness arrives, that completion
runs on the user pool and that reservations are released after cleanup.
Load-dependent latency validation remains follow-up work.

HTTP `HEAD` requests finish after response headers, including when Content-Length
describes a nonempty GET representation and the connection remains open.
The native test harness requires empty guest TLS on callback threads, while
allowing the runtime to notify synchronously on its owner during a poll/wait race.

The WASM output transform reserves the larger of the maximum input and output
row sizes for each buffered row. `GetFreeRows()` reports the remaining slots
under both `MaxBufferedRows` and `MaxBufferedBytes`, counting queued inputs,
in-flight rows and undelivered results. `GetFreeSpace()` reports the bytes
available for those slots. DQ applies the row limit to each batch even when
channel overcommit allows more bytes. Delivering results frees slots and
resumes the compute actor.

Per-call aliases and the common metric schema are documented in [MONITORING.md](MONITORING.md).
