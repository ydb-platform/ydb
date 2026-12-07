# Диагностика клиентов топиков по метрикам SDK

В этой статье описаны типовые сценарии поиска причин задержек чтения, записи и подтверждения сообщений по [метрикам топиков](../reference/ydb-sdk/observability/metrics/opentelemetry.md#topic-metrics) {{ ydb-short-name }} SDK. Имена метрик в сценариях указаны без префиксов `ydb.topic.reader.` и `ydb.topic.writer.`. Как агрегировать метрики во времени и между экземплярами приложения, описано в разделе [{#T}](../reference/ydb-sdk/observability/metrics/opentelemetry.md#topic-aggregation).

{% note info %}

Гистограммы `message.processing.duration` и `compression.duration` публикуются только для сообщений со сжатием (`codec` не равен `RAW`). Перед выполнением соответствующих шагов проверьте поддержку этих метрик вашим SDK в [справочнике](../reference/ydb-sdk/observability/metrics/opentelemetry.md#topic-metrics). Если SDK не публикует эти гистограммы или используется `RAW`, пропускайте проверки с их участием и выполняйте остальные шаги сценария.

{% endnote %}

## Reader читает медленно {#reader-slow}

1. Проверьте отставание на сервере по метрике [`topic.partition.lag_messages_max`](../reference/observability/metrics/index.md#topics_partitions). Если значение равно `0`, непрочитанных сообщений на сервере нет. Если оно растёт, Reader отстаёт — перейдите к метрикам SDK.
1. Проверьте `rate(delivered.messages)` — скорость, с которой SDK отдаёт сообщения приложению.
1. Проверьте `local_buffer.messages` и `local_buffer.message_age.max`. Если в буфере есть сообщения и их возраст растёт, SDK уже получил данные, но приложение не успевает их забирать. Если возраст не растёт, буфер движется.
1. Сравните `rate(received.messages)`, просуммированный по топикам, с `rate(received.bytes)`:

    - оба снизились — уменьшился входящий поток с сервера;
    - сообщений стало меньше, а байтов столько же — сообщения стали крупнее;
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
- `commit.queued` растёт быстрее `commit.acknowledged` — commit может ждать отправки или подтверждения сервера. Разрыв сам по себе не доказывает задержку: в Java SDK повторный commit уже подтверждённого диапазона увеличивает `commit.queued`, но не `commit.acknowledged`. Если `commit_offset.lag.max` при этом равен `0`, запрошенные offset уже подтверждены и задержки нет;
- `commit_offset.lag.max` растёт — запрошенный offset партиции ещё не подтверждён сервером.

На стороне сервера число незакоммиченных сообщений показывает метрика [`topic.partition.committed_lag_messages_max`](../reference/observability/metrics/index.md#topics_partitions).

## Партиции распределены неравномерно {#reader-partitions}

Сравните `partition_session.count` для одного и того же `topic` по экземплярам приложения: так видно, какие экземпляры читают много партиций, а какие простаивают.

## Запись остановилась {#writer-stopped}

1. Приложение пишет, но `rate(written.messages)` равен `0` — подтверждения от сервера не приходят.
1. Проверьте `session.errors`: `retry_decision="stop"` означает остановку Writer, повторяющиеся ошибки с `retry_decision="retry"` — попытки восстановить сессию.
1. Сопоставьте `rate(sending.messages)` и `sending.oldest_age`. Если входящий поток есть и возраст растёт, SDK принимает сообщения, но самое старое не подтверждено. Если входящего потока нет, проверьте вызовы записи и [заполнение буфера](#writer-buffer).

## Сообщения долго готовятся или ждут подтверждения {#writer-slow}

1. Сравните `message.processing.duration` и `compression.duration`. Если растут обе, проверьте размер сообщений и работу сжатия. Если растёт только время обработки, проверьте очереди SDK.
1. Если подготовка быстрая, но `sending.oldest_age` растёт, сообщение ждёт готовности потока записи или подтверждения сервера.
1. Если растёт `message.ack.duration`, проверьте `session.errors`, сеть и [серверные метрики топика](../reference/observability/metrics/index.md#topics).

## Один Writer завис, остальные пишут {#writer-stuck}

1. Найдите экземпляр приложения и `writer.name` с максимальным `sending.oldest_age`.
1. Для него сравните `rate(sending.messages)` и `rate(written.messages)` за один интервал и проверьте `session.errors`.

Общий поток может скрыть остановку одного Writer, поэтому для диагностики не агрегируйте метрики по `writer.name`.

## Буфер Writer заполняется {#writer-buffer}

1. Сравните `buffer.used.bytes` с `buffer.limit.bytes`. Если места для следующего сообщения не хватает, запись ждёт освобождения буфера или завершается ошибкой — в зависимости от SDK и способа записи.
1. Проверьте `buffer.wait.duration` — время ожидания места в буфере. Метрика записывает ожидание, после которого сообщение принято. Если запись не ждёт, а сразу завершается ошибкой, замера нет. Так работает асинхронная запись в Java SDK (`AsyncWriter.send`): при нехватке места метод сразу бросает `QueueOverflowException`, и короткое переполнение между сборами метрик надёжно видно только по этому исключению в приложении.
1. Причину заполнения ищите в `message.ack.duration`, `message.processing.duration` и `session.errors`.
1. Сравните `rate(sending.messages)` и `rate(sending.bytes)`: рост обоих означает рост нагрузки, рост только байтов — увеличение среднего размера сообщения.
