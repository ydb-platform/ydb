# Node-local IAM delegation control service

The service submits setup/revoke once and polls known operation IDs until
completion or the absolute polling deadline. Transport ambiguity never justifies
replaying a mutation. A failed call does not prove no delegation was created;
callers own durable recovery. This service does not persist delegation state.

`IamConfig` is a constructor-owned startup snapshot. Configure the service
identity, `ServiceControlEndpoint` and `SystemTokenName`, selecting an existing
enabled token-manager provider. The feature flag can start the node service
dynamically; configuration changes require restart. Turning the flag off leaves
an already running service available for outstanding requests.

During a rolling upgrade, keep startup files compatible with every binary that
reads them. Once those nodes recognize the new settings, add `iam_config` to
explicit `--yaml-config` files or `IamConfig` to positional protobuf files.
Restart the nodes one at a time to load the settings, then enable the feature.
Before starting an older binary, disable the flag and restore every startup
file it reads to the prior configuration. Older binaries reject the new section
in either format, including a positional file overridden by YAML.
Check cluster health after each node restart in both directions.

Setup, revoke and polling share one standard `TBackoff` in the node service.
Healthy calls run concurrently. A failure advances the version and deadline;
waiters recheck that version before one recovery call proceeds. Late outcomes
cannot reset a newer failure. A finite reservation permits recovery after a
caller disappears. This state is volatile and resets on node restart. Durable
cluster-wide scheduling belongs to the later service-tablet implementation.
Privileged callers own authorization and limits on request volume and payload
size. The shared backoff does not cap healthy concurrent requests.

Each request owns its deadlines, caller cookie, operation ID and intermediate
results. Token readiness, RPC replies and timeout events retain their delivery
order: a wake for one request cannot expire another request's queued response.
Shared backoff retains one logical timer owner and FIFO waiters; health changes
and owner cancellation notify waiters in the same actor turn. Unrelated events
do not trigger admission. Unique RPC cookies reject stale replies. Shutdown
cancels pending waits without sending new IAM requests. Local token-provider
failure does not assert an IAM service outage. Credentials are read again after
cooldown so rotation is observed before dispatch.

Errors distinguish rejected credentials from missing rights and include fixed
method-specific requirements. Remote messages, arbitrary detail types, token
manager diagnostics and credentials are excluded from returned diagnostics.
The existing `GRPC_CLIENT` debug logger has a separate scope and can include raw
IAM response and error text; the returned-diagnostic guarantee does not cover it.

Tests in `ut` cover request forwarding and mutation uncertainty, raw-error
redaction, token updates, real gRPC integration, startup/config notifications,
shared scheduling across operations, stale reports, exact deadlines and shutdown.
Shared admission/version tests live in `core/util/shared_backoff_ut`. Bulk
credential/backoff expiry, late replies and hard teardown are tested through
the real service actor in `ut`. Existing upstream event IDs/config fields are preserved;
the existing request/result API is retained. This PR adds no tablet type or persisted schema.
