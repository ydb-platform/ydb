# Using timeouts

This section describes available timeouts and provides examples of their usage in various programming languages.

## Prerequisites for using timeouts {#intro}

The timeout mechanism in {{ ydb-short-name }} is designed to:

* Make sure the query execution time doesn't exceed a certain interval after which its result is not interesting for further use.
* Detect network connectivity issues.

Both of these use cases are important for ensuring the fault tolerance of the entire system. Let's take a closer look at timeouts.

## Operation timeout {#operational}

The ``operation_timeout`` value shows the time during which the query result is interesting to the user. If the operation fails during this time, the server returns an error with the ``Timeout`` code and tries to terminate the query, but its cancellation is not guaranteed. So the query that the user was returned the ``Timeout`` error for can be both successfully executed on the server and canceled.

## Timeout for canceling an operation {#cancel}

The ``cancel_after`` value shows the time after which the server will start canceling the query, if it can be canceled. If canceled, the server returns the ``Cancelled`` error code.

## Transport timeout {#transport}

The client must set a transport timeout for each query. This value lets you determine the amount of time that the client is ready to wait for a response from the server. If the server doesn't respond during this time, the client will get a transport error with the ``DeadlineExceeded`` code. Be sure to set such a client timeout value that won't trigger transport timeouts under the normal operation of the application and network.

## Detecting a broken connection with gRPC keepalive {#grpc-keepalive}

Always set a [query deadline](#transport). The SDK also uses gRPC keepalive to detect broken connections. The default settings work for most applications.

Consider changing them if the detection time doesn't meet your needs or your proxy limits how often clients can send PINGs.

The client sends an HTTP/2 PING frame and waits for an acknowledgment. The peer can acknowledge a PING even if the query has stalled.

The Go SDK enables keepalive by default. After 10 seconds without receiving data on the connection, gRPC sends a PING. If it receives nothing from the server for another 10 seconds, gRPC closes the connection.

{% cut "Why a Go SDK callback may process the same rows more than once after a connection failure" %}

Suppose you set a one-minute query deadline and stream the results of `s.Query` inside the `db.Query().Do` callback. The network stops delivering packets just after the client receives the first batch of results. Reading the next batch may fail with an `Unavailable` error about 20 seconds later. If the connection fails with only 5 seconds left before the query deadline, the client may stop waiting before gRPC sends the PING. To apply the deadline when reading results, pass the same `ctx` with the deadline to `s.Query`, `NextResultSet`, and `NextRow`.

With `query.WithIdempotent()`, the SDK may retry the operation if the callback returns `Unavailable`. On each retry, the SDK runs the entire callback again. This means you may process the same rows more than once. If the retry succeeds, `Do` returns `nil`.

If you collect rows in a list, create a new list for each attempt. If you send them to an external system, make the writes idempotent.

{% endcut %}

Shorter intervals generate more traffic. If the PING timeout is too short, a temporary network delay can cause gRPC to close a healthy connection.

| SDK | How to set the PING interval and timeout | Default interval and timeout | PINGs without active calls by default |
|---|---|---|---|
| Go | `Time` and `Timeout` in `keepalive.ClientParameters`. The minimum interval in grpc-go is 10 seconds | 10 seconds each | Yes |
| Python | `DriverConfig.grpc_keep_alive_timeout` sets both values in milliseconds | 10 seconds each | No |
{% if oss == true %}
| C++ | `TDriverConfig::SetGRpcKeepAliveTimeout` sets both values for connections to nodes found through discovery. For discovery itself, both values are fixed at 10 seconds | 10 seconds each | Yes |
{% endif %}

If the first query after an idle period fails, check whether a proxy closes idle connections and whether it counts PING frames as activity. If the logs show a `GOAWAY` frame with `too_many_pings`, identify the peer that sent it. Check how often it allows clients to send PINGs and whether it allows them without active calls.

{% cut "How to comply with a proxy's keepalive policy in the Go SDK" %}

If the proxy terminates the client's HTTP/2 connection, a PING acknowledgment confirms only that the client can reach the proxy. The connection between the proxy and {{ ydb-short-name }} may still be broken.

Suppose your proxy allows keepalive PINGs at most once a minute and only during active gRPC calls. Pass the following option to `ydb.Open` to meet these requirements and keep the 10-second timeout.

```go
ydb.With(config.WithGrpcOptions(grpc.WithKeepaliveParams(keepalive.ClientParameters{
    Time:                time.Minute,
    Timeout:             10 * time.Second,
    PermitWithoutStream: false,
})))
```

With `PermitWithoutStream: false`, gRPC sends keepalive PINGs only during active calls. An open `AttachSession` stream for a pooled session counts as an active call even between SQL queries.

If a call remains active and the network stops delivering packets, gRPC detects the failure about 70 seconds after the client last received data. If the client received the last data on the connection during a query with a one-minute deadline, the deadline expires first. After an idle period, keepalive may detect the failure first.

{% endcut %}

## Using timeouts {#usage}

We recommend that you always set an operation timeout and transport timeout. The value of the transport timeout should be 50-100 milliseconds more than that of the operation timeout, that way there is some time left for the client to get a server error with the ``Timeout`` code.

Timeout usage example:

{% list tabs %}

- Python

  ```python
  import ydb

  def execute_in_tx(session, query):
    settings = ydb.BaseRequestSettings()
    settings = settings.with_timeout(0.5)  # transport timeout
    settings = settings.with_operation_timeout(0.4)  # operation timeout
    settings = settings.with_cancel_after(0.4)  # cancel after timeout
    session.transaction().execute(
        query,
        commit_tx=True,
        settings=settings,
    )
  ```

{% if oss == true %}

- C++

  ```cpp
  #include <ydb/public/sdk/cpp/client/ydb.h>
  #include <ydb/public/sdk/cpp/client/ydb_table.h>
  #include <ydb/public/sdk/cpp/client/ydb_value.h>

  using namespace NYdb;
  using namespace NYdb::NTable;

  TAsyncStatus ExecuteInTx(TSession& session, TString query, TParams params) {
    return session.ExecuteDataQuery(
        query
        , TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()
        , TExecDataQuerySettings()
        .OperationTimeout(TDuration::MilliSeconds(300))  // operation timeout
        .ClientTimeout(TDuration::MilliSeconds(400))   // transport timeout
        .CancelAfter(TDuration::MilliSeconds(300)));  // cancel after timeout
  }
  ```

{% endif %}

- Go

  ```go
  import (
    "context"
    "time"

    ydb "github.com/ydb-platform/ydb-go-sdk/v3"
    "github.com/ydb-platform/ydb-go-sdk/v3/table"
  )

  func executeInTx(ctx context.Context, s table.Session, query string) {
  ctx, cancel := context.WithTimeout(ctx, time.Millisecond*500) // transport timeout
  defer cancel()
  ctx = ydb.WithOperationTimeout(ctx, time.Millisecond*400)     // operation timeout
  ctx = ydb.WithOperationCancelAfter(ctx, time.Millisecond*400) // cancel after timeout
  tx := table.TxControl(table.BeginTx(table.WithSerializableReadWrite()), table.CommitTx())
  _, res, err := s.Execute(ctx, tx, query, table.NewQueryParameters())
  }
  ```

{% endlist %}

