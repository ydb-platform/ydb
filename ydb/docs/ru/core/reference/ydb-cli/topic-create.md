# Создание топика

С помощью подкоманды `topic create` вы можете создать новый топик.

Общий вид команды:

```bash
{{ ydb-cli }} [global options...] topic create [options...] <topic-path>
```

* `global options` — [глобальные параметры](commands/global-options.md).
* `options` — [параметры подкоманды](#options).
* `topic-path` — путь топика.

Посмотрите описание команды создания топика:

```bash
{{ ydb-cli }} topic create --help
```

## Параметры подкоманды {#options}

Имя | Описание
---|---
`--partitions-count`| Количество [партиций](../../concepts/datamodel/topic.md#partitioning) топика.<br/>Значение по умолчанию — `1`.
`--retention-period` | Время хранения данных в топике. Положительное число с указанием единицы измерения.<br/>Поддерживаются следующие единицы:<ul><li>`s` – секунды;</li><li>`m` – минуты;</li><li>`h` – часы;</li><li>`d` – дни.</li></ul>Значение по умолчанию — `24h`.
`--partition-write-speed-kbps` | Максимальная скорость записи в [партицию](../../concepts/datamodel/topic.md#partitioning), задается в КиБ/с.<br/>Значение по умолчанию — `1024`.
`--retention-storage-mb` | Объём хранения на одну партицию в МиБ. При очистке по объёму старейший блок можно удалить, только если после этого останется не меньше заданного объёма данных. Из-за размера блоков и неподтверждённых сообщений у важных читателей фактический объём может быть больше. Ограничение по объёму несовместимо с автопартиционированием и разделяемыми читателями.<br/>По умолчанию используется `0` (без ограничения по объёму).
`--auto-partitioning-strategy` | [Режим автопартиционирования](../../concepts/datamodel/topic.md#autopartitioning_modes). Возможные значения:<ul><li>`up` — количество партиций топика при изменении нагрузки может увеличиваться, но не уменьшаться;</li><li>`paused` — автопартиционирование на топике приостановлено;</li><li>`disabled` — автопартиционирование отключено.</li></ul>Значение по умолчанию — `disabled`.<br/>
`--supported-codecs` | Поддерживаемые методы сжатия данных. Задаются через запятую.<br/>Значение по умолчанию — `raw`.<br/>Возможные значения:<ul><li>`RAW` — без сжатия;</li><li>`ZSTD` — сжатие [zstd](https://ru.wikipedia.org/wiki/Zstandard);</li><li>`GZIP` — сжатие [gzip](https://ru.wikipedia.org/wiki/Gzip);</li><li>`LZOP` — сжатие [lzop](https://ru.wikipedia.org/wiki/Lzop).</li></ul>
`--metering-mode` | Режим тарификации топика для serverless базы данных.<br/>Возможные значения:<ul><li>`request-units` — по фактическому использованию.</li><li>`reserved-capacity` — по выделенным ресурсам.</li></ul>

## Примеры {examples}

{% include [ydb-cli-profile](../../_includes/ydb-cli-profile.md) %}

Создание топика с 2 партициями, методами сжатия `RAW` и `GZIP`, временем хранения сообщений 2 часа и путем `my-topic`:

```bash
{{ ydb-cli }} -p quickstart topic create \
  --partitions-count 2 \
  --supported-codecs raw,gzip \
  --retention-period 2h \
  my-topic
```

Посмотрите параметры созданного топика:

```bash
{{ ydb-cli }} -p quickstart scheme describe my-topic
```

Результат:

```text
RetentionPeriod: 2h
PartitionsCount: 2
SupportedCodecs: RAW, GZIP
```
