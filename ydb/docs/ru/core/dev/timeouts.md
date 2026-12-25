# Использование таймаутов

В разделе приведено описание доступных таймаутов и представлены примеры использования на различных языках программирования.

## Предпосылки к использованию таймаутов {#intro}

Механизм таймаутов в {{ ydb-short-name }} призван решить следующие проблемы:

* Не дать запросу выполнятся так долго, что результат запроса становится не интересен для дальнейшего использования.
* Обнаружить проблемы сетевой связности.

Оба этих случая важны для обеспечения отказоустойчивости системы в целом. Рассмотрим таймауты подробнее.

## Таймаут на операцию {#operational}

Значение ``operation_timeout`` определяет время, в течение которого результат запроса интересен пользователю. Если за данное время операция не выполнилась, сервер возвращает ошибку c кодом ``Timeout`` и попытается прекратить выполнение запроса, однако отмена запроса не гарантируется. Таким образом, запрос, на который пользователю была возвращена ошибка ``Timeout``, может быть как успешно выполнен на сервере, так и отменен.

## Таймаут отмены операции {#cancel}

Значение ``cancel_after`` определяет время, через которое сервер начнет отмену запроса, если отменить запрос возможно. В случае успешной отмены запроса сервер вернет ошибку с кодом ``Cancelled``.

## Транспортный таймаут {#transport}

На каждый запрос клиент должен выставить транспортный таймаут. Данное значение позволяет определить количество времени, которое клиент готов ждать ответа от сервера. Если за данное время сервер не ответил, то клиенту будет возвращена транспортная ошибка c кодом ``DeadlineExceeded``. Важно выставить такое значение клиентского таймаута чтоб при нормальной работе приложения и сети транспортные таймауты не срабатывали.

{% note tip %}

Лучше выставлять транспортный таймаут с запасом относительно времени (измеренного во время нагрузочного тестирования или тестирования на отказ) ответа на запрос.

Например, можно использовать удвоенное значение 99-го перцентиля времени ответа. Иными словами, таймаут должен равняться $2 × P99$

Время ответа для конкретного запроса нужно измерять в коде клиента (не стоит использовать метрики времени ответа, которые предоставляет сервер, или данные из статистики запроса).

{% endnote %}

## Обнаружение обрыва соединения с помощью gRPC keepalive {#grpc-keepalive}

Всегда устанавливайте [дедлайн запроса](#transport). Для обнаружения обрывов соединения SDK дополнительно использует механизм gRPC keepalive. В большинстве случаев достаточно настроек по умолчанию.

Изменять их имеет смысл, если вас не устраивает время обнаружения обрыва соединения или используемый прокси ограничивает частоту проверок.

Клиент отправляет кадр HTTP/2 PING и ждёт подтверждения. Сервер может ответить на PING, даже если запрос завис.

В Go SDK keepalive включён по умолчанию. Если в течение 10 секунд по соединению не поступают данные, gRPC отправляет PING. Если за следующие 10 секунд от сервера ничего не поступит, gRPC закроет соединение.

{% cut "Почему после обрыва обработчик в Go SDK может получить одни и те же строки дважды" %}

Например, вы задали для запроса дедлайн в одну минуту. В обработчике `db.Query().Do` вы вызываете `s.Query` и читаете результат по частям. Сразу после получения первой порции результата сеть перестала пропускать пакеты. Примерно через 20 секунд чтение следующей порции может завершиться ошибкой `Unavailable`. Если на момент обрыва до дедлайна оставалось всего 5 секунд, клиент может прекратить ожидание ещё до отправки PING. Чтобы дедлайн действовал и при чтении результата, передавайте один и тот же `ctx` с дедлайном в `s.Query`, `NextResultSet` и `NextRow`.

С опцией `query.WithIdempotent()` SDK может повторить операцию, если обработчик вернул `Unavailable`. При повторной попытке SDK заново выполняет весь обработчик. Учитывайте, что уже полученные строки результата могут быть обработаны повторно. Если попытка успешна, `Do` вернёт `nil`.

Если вы собираете строки в список, создавайте новый список при каждой попытке. Если отправляете их во внешнюю систему, обеспечьте идемпотентность записи.

{% endcut %}

Чем короче интервал, тем больше служебного трафика. При слишком коротком таймауте ответа на PING временная задержка в сети может привести к закрытию исправного соединения.

| SDK | Как задать интервал и таймаут ответа на PING | Интервал и таймаут по умолчанию | PING без активных вызовов по умолчанию |
|---|---|---|---|
| Go | `Time` и `Timeout` в `keepalive.ClientParameters`. Минимальный интервал в grpc-go — 10 секунд | По 10 секунд | Да |
| Python | `DriverConfig.grpc_keep_alive_timeout` задаёт оба значения в миллисекундах | По 10 секунд | Нет |
{% if oss == true %}
| C++ | `TDriverConfig::SetGRpcKeepAliveTimeout` задаёт оба значения для соединений с узлами, найденными через discovery. Для самого discovery оба значения фиксированы и равны 10 секундам | По 10 секунд | Да |
{% endif %}

Если первый запрос после простоя завершается ошибкой, проверьте, не закрывает ли прокси простаивающие соединения и учитывает ли он PING как активность. Если в логах есть `GOAWAY` с причиной `too_many_pings`, выясните, какой узел отправил этот кадр. Проверьте, как часто узел разрешает отправлять PING и допускает ли их без активных вызовов.

{% cut "Как учесть ограничения прокси в Go SDK" %}

Если HTTP/2-соединение клиента заканчивается на прокси, ответ на PING подтверждает связь только с прокси. Соединение между прокси и {{ ydb-short-name }} при этом может быть разорвано.

Допустим, прокси разрешает проверки keepalive не чаще раза в минуту и только при активных вызовах gRPC. Передайте в `ydb.Open` следующую опцию, сохранив таймаут ответа в 10 секунд.

```go
ydb.With(config.WithGrpcOptions(grpc.WithKeepaliveParams(keepalive.ClientParameters{
    Time:                time.Minute,
    Timeout:             10 * time.Second,
    PermitWithoutStream: false,
})))
```

При `PermitWithoutStream: false` gRPC проверяет соединение только во время активных вызовов. Открытый поток `AttachSession` для сессии в пуле считается активным вызовом даже между SQL-запросами.

Если сеть перестанет пропускать пакеты и вызов останется активным, gRPC обнаружит обрыв примерно через 70 секунд после получения последних данных. Если последние данные по соединению пришли во время запроса с минутным дедлайном, дедлайн сработает раньше. После простоя соединения первым может сработать keepalive.

{% endcut %}

## Применение таймаутов {#usage}

### TableService {#usage-tableservice}

Всегда рекомендуется устанавливать и таймаут на операцию, и транспортный таймаут. Значение транспортного таймаута следует делать на 50-100 миллисекунд больше, чем значение таймаута на операцию, чтобы оставался некоторый запас времени, за который клиент сможет получить серверную ошибку c кодом ``Timeout``.

Пример использования таймаутов:

{% list tabs group=lang %}

* Python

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

* C++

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

* Go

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

### QueryService {#usage-queryservice}

QueryService использует исключительно клиентские таймауты (дедлайны). Значение по умолчанию не задано, поэтому время выполнения запроса не ограничено.

Рекомендуется всегда явно устанавливать таймаут, чтобы не ждать ответов на запросы, которые уже не нужны. Это также позволяет избежать бесконечного ожидания ответа от сервера в условиях нестабильной сети. Обнаружить обрыв соединения до истечения таймаута помогает [gRPC keepalive](#grpc-keepalive).

{% list tabs group=lang %}

* Python

  ```python
  import ydb
  
  settings = (
      ydb.BaseRequestSettings()
      .with_timeout(5)
  )
  
  for result_set in session.execute(query, settings=settings):
      ...
  
  # Or via pool with retry
  result_sets = pool.execute_with_retries(query, settings=settings)
  ```

{% if oss == true %}

* C++

  ```cpp
  #include <ydb-cpp-sdk/client/query/client.h>
  
  auto settings = NYdb::NQuery::TExecuteQuerySettings()
      .Deadline(TDeadline::AfterDuration(std::chrono::seconds(5)));
  
  auto result = session.ExecuteQuery(
      query,
      NYdb::NQuery::TTxControl::NoTx(),
      {},
      settings
  ).GetValueSync();
  ```

{% endif %}

* Go

  ```go
  import (
      "context"
      "time"
      "github.com/ydb-platform/ydb-go-sdk/v3"
  )
  
  ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
  defer cancel()
  
  err := db.Query().Do(ctx, func(ctx context.Context, s query.Session) error {
      res, err := s.Query(ctx, `SELECT 1`)
      return err
  }, query.WithIdempotent())
  ```

* Java

  ```java
  import tech.ydb.query.settings.ExecuteQuerySettings;
  import java.time.Duration;
  
  ExecuteQuerySettings settings = ExecuteQuerySettings.newBuilder()
      .withRequestTimeout(Duration.ofSeconds(5))
      .build();
  
  session.createQuery(query, TxMode.NONE, Params.empty(), settings)
      .execute(part -> {
          ResultSetReader rs = part.getResultSetReader();
          // ...
      }).join();
  
  ```

{% endlist %}