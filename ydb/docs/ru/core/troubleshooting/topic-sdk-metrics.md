# Диагностика клиентов топиков по метрикам SDK

В этой статье описаны типовые сценарии поиска причин задержек чтения, записи и подтверждения сообщений по [метрикам топиков](../reference/ydb-sdk/observability/metrics/opentelemetry.md#topic-metrics) {{ ydb-short-name }} SDK. Имена метрик в сценариях указаны без префиксов `ydb.topic.reader.` и `ydb.topic.writer.`. Как агрегировать метрики во времени и между экземплярами приложения, описано в разделе [{#T}](../reference/ydb-sdk/observability/metrics/opentelemetry.md#topic-aggregation).

{% note info %}

В Java SDK обе гистограммы Reader (`message.processing.duration` и `compression.duration`) и гистограмма Writer `compression.duration` публикуются только для сообщений со сжатием (`codec` не равен `RAW`). Гистограмма Writer `message.processing.duration` публикуется и для `RAW`. C# SDK эти гистограммы не публикует. Перед выполнением соответствующих шагов проверьте поддержку метрик вашим SDK в [справочнике](../reference/ydb-sdk/observability/metrics/opentelemetry.md#topic-metrics). Пропускайте только проверки недоступных гистограмм и выполняйте остальные шаги сценария.

{% endnote %}

## Reader читает медленно {#reader-slow}

1. Проверьте отставание на сервере по метрике [`topic.partition.read.lag_messages_max`](../reference/observability/metrics/index.md#topics_partitions). Если значение равно `0`, непрочитанных сообщений на сервере нет. Если оно растёт, Reader отстаёт — перейдите к метрикам SDK.
1. Проверьте `rate(delivered.messages)` — скорость, с которой SDK отдаёт сообщения приложению.
1. Проверьте `local_buffer.messages` и `local_buffer.message_age.max`. Если в буфере есть сообщения и их возраст растёт, данные задерживаются между приёмом SDK и выдачей приложению. Проверьте, как приложение вызывает чтение, и работу декомпрессии. Если возраст не растёт, буфер движется.
1. Сравните `rate(received.messages)`, просуммированный по топикам, с `rate(received.bytes)`:

    - оба снизились — уменьшился входящий поток с сервера;
    - сообщений стало меньше, а байтов столько же: сообщения могли стать крупнее; также проверьте ошибки и переподключения, поскольку ответы для закрытых сессий учитываются в байтах, но не в числе принятых сообщений;
    - оба стабильны, а `rate(delivered.messages)` снизился — задержка внутри SDK после приёма данных.

1. Сравните `message.processing.duration` и `compression.duration`. Если растут обе, проверьте объём данных и работу декомпрессии. Если растёт только время обработки, проверьте очереди SDK.

SDK не измеряет время обработки сообщения в коде приложения: оно начинается после выдачи сообщения и не входит в `message.processing.duration`.

## Сообщения перестали поступать приложению {#reader-stopped}

1. `rate(delivered.messages)` равен `0` — SDK не отдаёт сообщения приложению.
1. Проверьте `partition_session.count`: есть ли у экземпляра приложения открытые сессии партиций.
1. Проверьте `local_buffer.messages`. Если сообщения в буфере есть и `local_buffer.message_age.max` растёт, данные уже в SDK — проверьте, вызывает ли приложение чтение. Если буфер пуст, SDK ждёт данные от сервера.
1. Проверьте `session.errors`. Ошибки с `retry_decision="stop"` означают, что Reader окончательно остановлен. Постоянно повторяющиеся ошибки с `retry_decision="retry"` — цикл переподключений.
1. Проверьте `credit_balance_bytes`. Если он больше нуля, а `rate(received.messages)` и `rate(received.bytes)` равны `0`, SDK готов принимать данные, но сервер их не передаёт — проверьте сервер и сеть. Если он около нуля при пустом буфере, SDK не запросил новые данные.

## Commit не продвигается {#reader-commit}

Сравните скорость роста счётчиков в цепочке `delivered.messages` → `commit.queued` → `commit.acknowledged`:

- `delivered.messages` растёт, а `commit.queued` нет — приложение не вызывает commit или вызывает его реже ожидаемого;
- `commit.queued` растёт быстрее `commit.acknowledged` — commit ждёт отправки или подтверждения сервера;
- `commit_offset.lag.max` растёт — запрошенный offset партиции ещё не подтверждён сервером.

На стороне сервера число незакоммиченных сообщений показывает метрика [`topic.partition.committed_lag_messages_max`](../reference/observability/metrics/index.md#topics_partitions).

## Партиции распределены неравномерно {#reader-partitions}

В Java SDK сравните `partition_session.count` для одного и того же `topic` по экземплярам приложения: так видно, какие экземпляры читают много партиций, а какие простаивают. В C# SDK метрика показывает общее количество сессий Reader: сравнивайте Reader с одинаковым набором топиков.

## Запись остановилась {#writer-stopped}

1. Приложение пишет, но `rate(written.messages)` равен `0` — подтверждения от сервера не приходят.
1. Проверьте `session.errors`: `retry_decision="stop"` означает остановку Writer, повторяющиеся ошибки с `retry_decision="retry"` — попытки восстановить сессию.
1. Сопоставьте `rate(sending.messages)` и `sending.oldest_age`. Если входящий поток есть и возраст растёт, SDK принимает сообщения, но самое старое не подтверждено. Если входящего потока нет, проверьте вызовы записи и [заполнение буфера](#writer-buffer).

## Сообщения долго готовятся или ждут подтверждения {#writer-slow}

1. Сравните `message.processing.duration` и `compression.duration`. Если растут обе, проверьте размер сообщений и работу сжатия. Если растёт только время обработки, проверьте очереди SDK.
1. Если подготовка быстрая, но `sending.oldest_age` растёт, SDK уже передал сообщение на отправку и ждёт подтверждения сервера. Нулевое значение `sending.oldest_age` не исключает задержку до первой отправки: проверьте `buffer.used.bytes` и `session.errors`.
1. Если растёт `message.ack.duration`, проверьте `session.errors`, сеть и [серверные метрики топика](../reference/observability/metrics/index.md#topics).

## Один Writer завис, остальные пишут {#writer-stuck}

1. Найдите экземпляр приложения и `writer.name` с максимальным `sending.oldest_age`.
1. Для него сравните `rate(sending.messages)` и `rate(written.messages)` за один интервал и проверьте `session.errors`.

Общий поток может скрыть остановку одного Writer, поэтому для диагностики не агрегируйте метрики по `writer.name`.

## Буфер Writer заполняется {#writer-buffer}

1. Сравните `buffer.used.bytes` с `buffer.limit.bytes`. Если места для следующего сообщения не хватает, запись ждёт освобождения буфера или завершается ошибкой — в зависимости от SDK и способа записи.
1. Проверьте `buffer.wait.duration` — время ожидания места в буфере. Короткое переполнение между сборами метрик видно именно здесь, а не по `buffer.used.bytes`.
1. Причину заполнения ищите в `message.ack.duration`, `message.processing.duration` и `session.errors`.
1. Сравните `rate(sending.messages)` и `rate(sending.bytes)`: рост обоих означает рост нагрузки, рост только байтов — увеличение среднего размера сообщения.
