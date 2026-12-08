# Query Service session closure metric

This OpenTelemetry SDK metric tracks Query Service session closures on the client side.

| Name | Type | Unit | Description |
| --- | --- | --- | --- |
| `ydb.query.session.closed` | Counter | `{session}` | Monotonic counter of closed sessions, broken down by reason, since the pool was created. |

## Attributes {#attributes}

| Name | Applies to | Value |
| --- | --- | --- |
| `reason` | `ydb.query.session.closed` | Reason for closing the session. Possible values are listed below. |

Possible values of the `reason` attribute:

- `pool_idle_timeout`: the pool removed an inactive session after an idle timeout;
- `pool_graceful_shutdown`: the pool shut down gracefully and closed its sessions;
- `client_timeout`: the query result stream exceeded the client transport timeout;
- `client_cancelled`: the client closed an unfinished query result stream;
- `attach_closed`: the server closed an active `AttachSession` stream;
- `transport_error`: the session was removed from service due to a transport error, including an `Unavailable` error during query execution or an `AttachSession` stream error;
- `node_shutdown`: the server notified the client that the node was shutting down gracefully;
- `session_shutdown`: the server notified the client that the session was closing normally;
- `bad_session`: the server returned the `BadSession` or `SessionExpired` status;
- `session_busy`: the server returned the `SessionBusy` status.

Supported `reason` values depend on the SDK: each SDK reports only the session closure reasons its implementation recognizes.
