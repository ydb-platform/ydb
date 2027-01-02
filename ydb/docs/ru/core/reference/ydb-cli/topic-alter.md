# Изменение топика

С помощью подкоманды `topic alter` вы можете изменить [созданный ранее](topic-create.md) топик.

Общий вид команды:

```bash
{{ ydb-cli }} [global options...] topic alter [options...] <topic-path>
```

* `global options` — [глобальные параметры](commands/global-options.md).
* `options` — [параметры подкоманды](#options).
* `topic-path` — путь топика.

Посмотрите описание команды изменения топика:

```bash
{{ ydb-cli }} topic alter --help
```

## Параметры подкоманды {#options}

При исполнении команды будут изменены значения тех параметров, которые заданы в командной строке. Значения остальных параметров останутся без изменений.

Имя | Описание
---|---
`--partitions-count`| Количество [партиций](../../concepts/datamodel/topic.md#partitioning) топика. Возможно только увеличение количества партиций.
`--retention-period` | Время хранения данных в топике. Положительное число с указанием единицы измерения.<br/>Поддерживаются следующие единицы:<ul><li>`s` – секунды;</li><li>`m` – минуты;</li><li>`h` – часы;</li><li>`d` – дни.</li></ul>
`--partition-write-speed-kbps` | Максимальная скорость записи в [партицию](../../concepts/datamodel/topic.md#partitioning), задается в КиБ/с.<br/>Если параметр не указан, сохраняется текущее ограничение скорости.
`--retention-storage-mb` | Объём хранения на одну партицию в МиБ. При очистке по объёму старейший блок можно удалить, только если после этого останется не меньше заданного объёма данных. Из-за размера блоков и неподтверждённых сообщений у важных читателей фактический объём может быть больше. Ограничение по объёму несовместимо с автопартиционированием и разделяемыми читателями.<br/>Если параметр не указан, сохраняется текущее значение. Чтобы снять ограничение по объёму, укажите `0`.
`--auto-partitioning-strategy` | [Режим автопартиционирования](../../concepts/datamodel/topic.md#autopartitioning_modes). Возможные значения:<ul><li>`up` — количество партиций топика при изменении нагрузки может увеличиваться, но не уменьшаться;</li><li>`paused` — автопартиционирование на топике приостановлено.</li></ul>
`--supported-codecs` | Поддерживаемые методы сжатия данных.<br/>Возможные значения:<ul><li>`RAW` — без сжатия;</li><li>`ZSTD` — сжатие [zstd](https://ru.wikipedia.org/wiki/Zstandard);</li><li>`GZIP` — сжатие [gzip](https://ru.wikipedia.org/wiki/Gzip);</li><li>`LZOP` — сжатие [lzop](https://ru.wikipedia.org/wiki/Lzop).</li></ul>
`--metering-mode` | Режим тарификации топика для serverless базы данных.<br/>Возможные значения:<ul><li>`request-units` — по фактическому использованию.</li><li>`reserved-capacity` — по выделенным ресурсам.</li></ul>

## Примеры {#examples}

{% include [ydb-cli-profile](../../_includes/ydb-cli-profile.md) %}

Добавьте партицию и метод сжатия `lzop` [созданному ранее](topic-create.md) топику:

```bash
{{ ydb-cli }} -p quickstart topic alter \
  --partitions-count 3 \
  --supported-codecs raw,gzip,lzop \
  my-topic
```

Убедитесь, что параметры топика изменились:

```bash
{{ ydb-cli }} -p quickstart scheme describe my-topic
```

Результат:

```text
RetentionPeriod: 2h
PartitionsCount: 3
SupportedCodecs: RAW, GZIP, LZOP
```
