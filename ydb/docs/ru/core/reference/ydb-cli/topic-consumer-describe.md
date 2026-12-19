# Описание читателя топика

Команда `topic consumer describe` выводит настройки [читателя топика](../../concepts/datamodel/topic.md#consumer) и сведения о партициях. Чтобы получить [позицию чтения](../../concepts/datamodel/topic.md#consumer-offset) в каждой партиции, добавьте `--partition-stats`.

```bash
{{ ydb-cli }} [global options] topic consumer describe --consumer <name> [options] <topic-path>
```

Укажите [глобальные параметры](commands/global-options.md) перед `topic`. Обязательный аргумент `<topic-path>` задаёт путь к топику.

## Параметры {#options}

| Параметр | Описание |
| --- | --- |
| `-c`, `--consumer <name>` | Имя [добавленного ранее читателя](topic-consumer-add.md). Обязательный параметр. |
| `--partition-stats` | Запросить статистику партиций и чтения. |
| `--format FORMAT` | Формат вывода: `pretty` (по умолчанию) или `proto-json-base64` (ответ в формате JSON с двоичными строками в Base64). |

## Результат {#result}

В формате `pretty` команда выводит имя читателя, признак важности, начальный момент чтения и поддерживаемые кодеки. Если заданы период доступности данных и атрибуты читателя, команда также выводит их. В таблице партиций указаны номера партиций, их активность и связи с родительскими и дочерними партициями.

Опция `--partition-stats` добавляет к таблице диапазон смещений, объём данных, статистику записи и доступные сведения о чтении:

- `Committed offset`: подтверждённая позиция чтения.
- `Last read offset`: смещение следующего сообщения для чтения. После чтения сообщения со смещением `2` это значение равно `3`.
- `Reader name`: имя экземпляра читателя.
- `Read session id`: идентификатор сессии чтения.

## Пример {#example}

В тестовой базе данных `/Root/test` [создайте топик](topic-create.md) `orders` с двумя партициями, [добавьте читателя](topic-consumer-add.md) `analytics` и запросите его описание. Первые две команды при успехе ничего не выводят.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test topic create orders --partitions-count 2
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test topic consumer add --consumer analytics orders
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test topic consumer describe --consumer analytics orders
```

```text
Consumer analytics:
Important: No
Read from: 0
Supported codecs:
Attributes:
┌───────────────┬──────────────┐
│ Attribute     │ Value        │
├───────────────┼──────────────┤
│ _service_type │ data-streams │
└───────────────┴──────────────┘
Partitions:
┌───┬────────┬──────────┬───────────┐
│ # │ Active │ ChildIds │ ParentIds │
├───┼────────┼──────────┼───────────┤
│ 0 │ 1      │          │           │
│ 1 │ 1      │          │           │
└───┴────────┴──────────┴───────────┘
```
