# Копирование объектов схемы

Команда `scheme cp` (синоним `scheme copy`) создаёт копию строковой таблицы или директории со строковыми таблицами в той же базе данных. Исходные объекты остаются на месте.

```bash
{{ ydb-cli }} [global options] scheme cp [options] <source> <destination>
```

Укажите [параметры подключения](../connect.md) перед `scheme`. Оба пути могут быть абсолютными или относительными от корня базы данных. Компонент `..` в пути не допускается.

| Аргумент | Описание |
| --- | --- |
| `<source>` | Путь к таблице или директории. Для директории обязательна опция `-r`. |
| `<destination>` | Новый путь или существующая директория. Во втором случае копия получит имя исходного объекта. Например, при копировании `shop/orders` в существующую директорию `archive` получится `archive/orders`. |

Родительская директория копии должна существовать. Команда не перезаписывает существующие объекты и не копирует директорию внутрь неё самой.

## Параметры {#options}

| Параметр | Описание |
| --- | --- |
| `-r`, `--recursive` | Скопировать директорию и строковые таблицы непосредственно в ней. Можно скопировать и пустую директорию. В текущей версии вложенные директории не поддерживаются. |
| `--best-effort` | При копировании директории пропустить объекты неподдерживаемых типов, включая вложенные директории. Команда выведет их пути в стандартный поток ошибок и завершится с ненулевым кодом, если пропустила хотя бы один объект. |
| `--timeout DURATION` | Таймаут отдельного запроса к серверу. Например, `30s` или `1m`. Число без единиц измерения задаёт миллисекунды. |

По умолчанию команда проверяет содержимое директории до начала копирования. Если в ней есть неподдерживаемый объект, команда завершится с ошибкой, не создав директорию назначения.

Ошибка копирования таблицы останавливает команду даже с `--best-effort`. Созданные объекты сохраняются: для каждой таблицы выполняется отдельный запрос. Чтобы скопировать несколько таблиц в одной транзакции, используйте [`tools copy`](../tools-copy.md).

## Примеры {#examples}

В примерах используется тестовая база `/Root/test` на `grpc://localhost:2136`. Создайте [директорию](dir.md#mkdir) и пустую таблицу с помощью [`sql`](../sql.md):

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme mkdir shop
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test sql -s 'CREATE TABLE `shop/orders` (id Uint64 NOT NULL, PRIMARY KEY (id));'
```

### Копирование директории {#directory}

Скопируйте директорию `shop` в новую директорию `archive`:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme cp -r shop archive
```

```text
Created directory: /Root/test/archive
Copied: /Root/test/shop/orders -> /Root/test/archive/orders
```

### Копирование одной таблицы {#table}

Создайте копию таблицы под другим именем:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme cp shop/orders shop/old_orders
```

```text
Copied: /Root/test/shop/orders -> /Root/test/shop/old_orders
```

Проверьте содержимое директории с помощью [`scheme ls`](scheme-ls.md). Опция `-1` выводит по одному имени на строку:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme ls -1 shop
```

```text
old_orders
orders
```

### Копирование с пропуском топика {#best-effort}

В этом примере в директории `shop` есть только таблица `orders`. Если вы уже скопировали её в `old_orders`, [удалите копию](scheme-rm.md#example) перед запуском. Добавьте в `shop` [топик](../topic-create.md) и скопируйте директорию с опцией `--best-effort`. Последняя команда выводит код завершения `scheme cp`.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test topic create shop/events
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme cp -r --best-effort shop partial
echo $?
```

Таблица скопирована, но из-за пропущенного топика команда вернула код `1`:

```text
Skipped: /Root/test/shop/events (Topic is not supported)
Created directory: /Root/test/partial
Copied: /Root/test/shop/orders -> /Root/test/partial/orders
1
```
