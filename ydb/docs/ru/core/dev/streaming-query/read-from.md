# Начало чтения из топика

Параметр `READ_FROM` определяет, с какого сообщения [потоковый запрос](../../concepts/streaming-query/streaming-query.md) начнёт чтение из [топика](../../concepts/datamodel/topic.md). По умолчанию новый запрос начинает чтение с конца топика и обрабатывает только новые сообщения.

{% note info %}

Для использования параметра `READ_FROM` должен быть включён [фича-флаг](../../reference/configuration/feature_flags.md#check-availability) `enable_streaming_query_read_from`.{% if feature_flags.enable_streaming_query_read_from == false %} По умолчанию флаг выключен.{% endif %}

{% endnote %}

## Выбор начальной позиции {#read-from}

Параметр `READ_FROM` указывается в блоке `WITH` команды [CREATE STREAMING QUERY](../../yql/reference/syntax/create-streaming-query.md) или в блоке `SET` команды [ALTER STREAMING QUERY](../../yql/reference/syntax/alter-streaming-query.md). Настройка применяется ко всем входным топикам запроса.

- `READ_FROM = EARLIEST` — читать с первого доступного сообщения в каждой партиции топика.
- `READ_FROM = LATEST` — читать только новые сообщения, поступившие с момента запуска запроса.
- `READ_FROM = Timestamp("2026-04-14T15:14:47.295226Z")` — читать сообщения, записанные в топик начиная с указанного момента.

Время начала чтения можно задать выражением типа [`Timestamp`](../../yql/reference/types/primitive.md#datetime). Выражение вычисляется один раз при выполнении команды `CREATE STREAMING QUERY` или `ALTER STREAMING QUERY`. Оно не должно зависеть от параметров запроса или данных из таблиц.

Для выбора начальной позиции используется время записи сообщения в топик ([`__ydb_write_time`](../../concepts/query_execution/topics.md#system-metadata)). Доли миллисекунды в значении `READ_FROM` отбрасываются. В примере выше чтение начнётся с `2026-04-14T15:14:47.295Z`.

Если сообщения за указанный период уже удалены из топика по истечении [срока хранения](../../concepts/datamodel/topic.md#retention-time), чтение начнётся с первого доступного сообщения.

## Примеры {#examples}

### Чтение с первого доступного сообщения {#earliest}

Запрос читает все доступные сообщения из топика `input_topic` и записывает их в топик `output_topic`. После этого запрос продолжает обрабатывать новые сообщения по мере их поступления. Колонка [`Data`](../../concepts/query_execution/topics.md#raw-read) содержит тело сообщения.

```yql
CREATE STREAMING QUERY my_streaming_query WITH (
    READ_FROM = EARLIEST
) AS
DO BEGIN

    INSERT INTO output_topic
    SELECT
        Data
    FROM
        input_topic;

END DO
```

### Чтение сообщений за последний час {#last-hour}

Запрос `my_streaming_query` прочитает сообщения за последний час и продолжит чтение новых сообщений. Функция [`CurrentUtcTimestamp()`](../../yql/reference/builtins/basic.md#current-utc) возвращает текущее время в UTC, а [`Interval("PT1H")`](../../yql/reference/types/primitive.md#datetime) задаёт интервал в один час.

```yql
ALTER STREAMING QUERY my_streaming_query SET (
    RUN = TRUE,
    READ_FROM = CurrentUtcTimestamp() - Interval("PT1H")
)
```

Для запуска остановленного запроса укажите `READ_FROM` и `RUN = TRUE` в одной команде. Для перезапуска работающего запроса достаточно указать `READ_FROM`.

## Повторное чтение сообщений {#restart}

При указании `READ_FROM` в команде `ALTER STREAMING QUERY` или `CREATE OR REPLACE STREAMING QUERY` чтение начинается с указанной позиции. Смещения чтения и состояния агрегаций из предыдущего [чекпоинта](checkpoints.md) не восстанавливаются. При последующем запуске без `READ_FROM` или восстановлении после сбоя запрос продолжит чтение с позиций, сохранённых в новом чекпоинте.

Если запрос использует [читателя](../../yql/reference/syntax/create-streaming-query.md#consumer-usage), при указании `EARLIEST` или времени в прошлом смещение читателя может быть сброшено на начало доступных данных в каждой партиции. Это позволяет повторно прочитать уже обработанные сообщения.

{% note warning %}

При повторной обработке сообщений в выходном топике могут появиться [дубликаты](guarantees.md#at-least-once). При указании `READ_FROM = LATEST` сообщения, поступившие в топик за время остановки запроса, будут пропущены.

{% endnote %}

## Изменение текста запроса {#change-query-text}

Чтобы изменить текст потокового запроса и задать начальную позицию чтения из топика, выполните команду [CREATE OR REPLACE STREAMING QUERY](../../yql/reference/syntax/create-streaming-query.md) с именем существующего запроса. В блоке `WITH` укажите параметр `READ_FROM`, а в блоке `AS DO BEGIN ... END DO` — новый текст запроса.

### Пересчёт окон при изменении текста запроса {#recompute-windows}

К моменту остановки запрос может уже прочитать часть событий окна, но ещё не записать результат агрегации. Если при изменении текста запроса восстановить только смещения чтения, эти события не попадут в результат.

Чтобы избежать [потери событий](guarantees.md#incomplete-windows-restart), укажите в `READ_FROM` время начала первого окна, для которого ещё не записан результат. Определите это окно по результатам, записанным до остановки запроса. Запрос может читать топик с отставанием, а закрытие окна зависит от [watermark](watermarks.md#usage). Все сообщения с начала этого окна должны ещё храниться в топике.

Например, потоковый запрос `event_counts` подсчитывает количество сообщений в топике `input_topic` за 10 минут с шагом 5 минут. Окна [HoppingWindow](../../yql/reference/syntax/select/group-by.md#group-by-hopping_window) строятся по времени записи сообщения в топик.

```yql
CREATE STREAMING QUERY event_counts AS
DO BEGIN

    $windows = (
        SELECT
            Unwrap(HOP_END()) AS WindowEnd,
            COUNT(*) AS EventCount
        FROM
            input_topic
        WITH (
            WATERMARK = __ydb_write_time - Interval("PT5S")
        )
        GROUP BY
            HoppingWindow(__ydb_write_time, "PT5M", "PT10M")
    );

    UPSERT INTO output_table
    SELECT
        WindowEnd,
        EventCount
    FROM
        $windows;

END DO
```

Запрос записывает в таблицу `output_table` время окончания окна `WindowEnd` (`Timestamp NOT NULL`, первичный ключ) и количество сообщений `EventCount` (`Uint64`). Функция [Unwrap](../../yql/reference/builtins/basic.md#unwrap) снимает опциональность результата `HOP_END()`.

Требуется изменить запрос так, чтобы он учитывал только сообщения с `Data = "success"`.

Допустим, 14 апреля 2026 года в 12:03 UTC запрос [остановили](../../yql/reference/syntax/alter-streaming-query.md#parameters-changing-examples). Последний записанный результат относится к окну с 11:50 до 12:00. Следующее окно начинается в 11:55 и заканчивается в 12:05. Если начать чтение с 12:00, в результат не попадут сообщения за первые 5 минут этого окна.

В команде `CREATE OR REPLACE STREAMING QUERY` укажем время начала чтения 11:55 UTC. Чтобы сохранить результаты предыдущего запроса, отфильтруем окна по времени их окончания после агрегации.

```yql
CREATE OR REPLACE STREAMING QUERY event_counts WITH (
    READ_FROM = Timestamp("2026-04-14T11:55:00Z")
) AS
DO BEGIN

    $windows = (
        SELECT
            Unwrap(HOP_END()) AS WindowEnd,
            COUNT(*) AS EventCount
        FROM
            input_topic
        WITH (
            WATERMARK = __ydb_write_time - Interval("PT5S")
        )
        WHERE Data = "success"
        GROUP BY
            HoppingWindow(__ydb_write_time, "PT5M", "PT10M")
    );

    UPSERT INTO output_table
    SELECT
        WindowEnd,
        EventCount
    FROM
        $windows
    WHERE WindowEnd > Timestamp("2026-04-14T12:00:00Z");

END DO
```

При повторном чтении в окно с 11:50 до 12:00 попадут только сообщения за последние 5 минут. Условие `WHERE WindowEnd > Timestamp("2026-04-14T12:00:00Z")` исключает это окно из результата. Иначе команда [UPSERT](table-writing.md) могла бы заменить записанный ранее результат [частичным](guarantees.md#partial-first-window).

В окно с 11:55 до 12:05 попадут сообщения, поступившие как до остановки запроса, так и за время остановки. Например, если сообщения с `Data = "success"` поступили в 11:58, 12:02 и 12:04, после закрытия окна запрос запишет в таблицу `EventCount = 3`.
