# Загрузка из NFS

Команда `import nfs` запускает на стороне сервера процесс загрузки из сетевой файловой системы ([Network File System](https://ru.wikipedia.org/wiki/Network_File_System), NFS) хостов кластера {{ ydb-short-name }} данных и информации об объектах схемы, в описанном в статье [Файловая структура](./file-structure.md) формате:

```bash
{{ ydb-cli }} [connection options] import nfs [options]
```

{% include [conn_options_ref.md](../commands/_includes/conn_options_ref.md) %}

{% include [limitation](_includes/limitation-restore-column-tables.md) %}

Команда `import nfs` создаёт таблицы целиком, поэтому пути для восстанавливаемых таблиц должны быть свободны. Если на сервере включён импорт директорий (`EnableDirectoryImport`), команда создаёт недостающие директории, в том числе пустые. Если целевая директория уже существует, команда использует её и сохраняет текущего владельца, права доступа и пользовательские атрибуты.

При необходимости догрузки данных в существующие таблицы воспользуйтесь [командой `tools restore`](./tools-restore.md) непосредственно на смонтированной NFS-директории.

## Параметры командной строки {#pars}

`[options]` - параметры команды:

### Параметры NFS {#nfs-params}

Команда загрузки из NFS требует указания монтированной директории (или поддиректории) общей для всех объектов, участвующих в загрузке. Так как загрузка производится в асинхронном режиме на всех хостах {{ ydb-short-name }}, указанная директория должна быть на каждом хосте {{ ydb-short-name }} и смонтирована в NFS.

`--fs-path PATH`: путь до монтированной директории (или поддиректории).

### Загружаемые объекты схемы базы данных {#objects}

{% include [import-objects-params.md](_includes/import-objects-params.md) %}

{% cut "Альтернативный способ" %}

{% include [import-alternative-syntax.md](_includes/import-alternative-syntax.md) %}

- В параметре `source`, `src` или `s` укажите путь к объекту относительно `--fs-path`. Параметр `--item` выбирает один объект по его физическому пути в выгрузке. Чтобы восстановить директорию вместе с содержимым, используйте `--include` с путём в исходной базе данных.
- В параметре `destination`, `dst` или `d` укажите целевой путь в базе данных. Команда создаст недостающие родительские директории.

{% include [import-alternative-syntax-warning.md](_includes/import-alternative-syntax-warning.md) %}

{% endcut %}

### Дополнительные параметры {#aux}

{% include [import-additional-params.md](_includes/import-additional-params.md) %}

{% include [import-resource-broker-note.md](_includes/import-resource-broker-note.md) %}

## Выполнение загрузки {#exec}

{% include [server-import-workflow.md](_includes/server-import-workflow.md) %}

### Результат запуска {#result}

При успешном исполнении команда `import nfs` выводит сводную информацию о поставленной в очередь операции загрузки из NFS, в заданном опцией `--format` формате. Фактическая загрузка производится сервером асинхронно. В сводной информации выводится ID операции, который может быть использован в дальнейшем для проверки статуса и действий с операцией:

{% include [import-operation-result-pretty-intro.md](_includes/import-operation-result-pretty-intro.md) %}

  ```text
  ┌───────────────────────────────────────────┬───────┬─────...
  | id                                        | ready | stat...
  ├───────────────────────────────────────────┼───────┼─────...
  | ydb://import/8?id=281474976788395&kind=fs | true  | SUCC...
  ├╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴┴╴╴╴╴╴...
  | Items:
  ...
  ```

{% include [import-operation-result-json-intro.md](_includes/import-operation-result-json-intro.md) %}

  ```json
  {"id":"ydb://import/8?id=281474976788395&kind=fs","ready":true, ... }
  ```

### Статус загрузки {#status}

{% include [import-operation-status-intro.md](_includes/import-operation-status-intro.md) %}

```bash
{{ ydb-cli }} -p quickstart operation get "ydb://import/8?id=281474976788395&kind=fs"
```

{% include [import-operation-status-after-get.md](_includes/import-operation-status-after-get.md) %}

### Завершение операции загрузки {#forget}

{% include [import-operation-forget-intro.md](_includes/import-operation-forget-intro.md) %}

```bash
{{ ydb-cli }} -p quickstart operation forget "ydb://import/8?id=281474976788395&kind=fs"
```

### Список операций загрузки {#list}

Для получения списка операций загрузки воспользуйтесь командой `operation list import/nfs`:

```bash
{{ ydb-cli }} -p quickstart operation list import/nfs
```

{% include [import-operation-list-tail.md](_includes/import-operation-list-tail.md) %}

## Примеры {#examples}

{% include [ydb-cli-profile.md](../../../_includes/ydb-cli-profile.md) %}

### Загрузка в корень базы данных {#example-full-db}

Загрузка в корень базы данных содержимого директории `/mnt/nfs/backups/export1` на файловой системе:

```bash
{{ ydb-cli }} -p quickstart import nfs \
  --fs-path /mnt/nfs/backups/export1
```

### Загрузка нескольких директорий {#example-specific-dirs}

Загрузка объектов из директорий `dir1` и `dir2` выгрузки, расположенной в `/mnt/nfs/backups/export1` на файловой системе, в одноименные директории базы данных:

```bash
{{ ydb-cli }} -p quickstart import nfs \
  --fs-path /mnt/nfs/backups/export1 \
  --include dir1 --include dir2
```

### Загрузка зашифрованной выгрузки {#example-encryption}

Загрузка одной таблицы, которая была выгружена по пути `dir/my_table`, в путь `dir1/dir/my_table` из зашифрованной выгрузки, расположенной в `/mnt/nfs/backups/export1` на файловой системе, с использованием секретного ключа из файла `~/my_secret_key`.

```bash
{{ ydb-cli }} -p quickstart import nfs \
  --fs-path /mnt/nfs/backups/export1 --destination-path dir1 \
  --include dir/my_table \
  --encryption-key-file ~/my_secret_key
```

### Получение идентификаторов операций {#example-list-oneline}

Для получения перечня идентификаторов операций загрузки в удобном для обработки в скриптах bash формате вы можете применить утилиту [jq](https://stedolan.github.io/jq/download/):

```bash
{{ ydb-cli }} -p quickstart operation list import/nfs --format proto-json-base64 | jq -r ".operations[].id"
```

Вы получите вывод, где в каждой новой строке находится идентификатор операции, например:

```text
ydb://import/8?id=281474976789577&kind=fs
ydb://import/8?id=281474976789526&kind=fs
ydb://import/8?id=281474976788779&kind=fs
```

По этим идентификаторам может быть, например, запущен цикл для завершения всех текущих операций:

```bash
{{ ydb-cli }} -p quickstart operation list import/nfs --format proto-json-base64 | jq -r ".operations[].id" | while read line; do {{ ydb-cli }} -p quickstart operation forget $line;done
```
