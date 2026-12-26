# Управление таблетками

Команды `admin tablet` позволяют выполнить программу MiniKQL в [локальной базе данных таблетки](../../../concepts/glossary.md#local-database) или перезапустить [таблетку](../../../concepts/glossary.md#tablet). В обеих командах укажите [идентификатор таблетки](../../../concepts/glossary.md#tabletid) (`TABLET_ID`), положительное целое число.

{% include [experimental-commands](_includes/experimental-commands.md) %}

Для обеих команд, в том числе для `execute --dry-run`, нужны [права администратора кластера](../../configuration/security_config.md#security-access-levels). Если список `security_config.administration_allowed_sids` не пуст, в нём должен быть SID пользователя или одной из его групп.

Укажите [параметры подключения](../connect.md) явно или выберите профиль с помощью `-p`. Путь к базе данных (`-d`) необязателен. Опция `--timeout DURATION` задаёт время ожидания ответа, например `5s`. Число без единиц измерения задаёт миллисекунды.

{% note warning %}

Программа MiniKQL может изменить внутреннее состояние таблетки. Перезапуск может временно нарушить её работу. CLI запрашивает подтверждение. [Глобальная опция](global-options.md) `-y` (`--assume-yes`) пропускает этот запрос.

{% endnote %}

## Выполнение программы MiniKQL {#execute}

```bash
{{ ydb-cli }} [global options...] admin tablet execute TABLET_ID (--program TEXT | --file PATH) [--dry-run] [--timeout DURATION]
```

Передайте программу одним из двух способов:

- `--program TEXT` принимает текст программы в командной строке.
- `--file PATH` читает текст программы из файла.

С опцией `--dry-run` сервер компилирует программу, но не выполняет её. Без этой опции CLI выводит результат выполнения в формате JSON, если программа вернула значение.

Например, для корневого [SchemeShard](../../../concepts/glossary.md#scheme-shard) сохраните в `read-path.mkql` программу, которая читает поля `Id` и `Name` из строки с ключом `1` в локальной таблице `Paths` и возвращает их в поле `row`:

```text
(
    (let key '('('Id (Uint64 '1))))
    (let select '('Id 'Name))
    (return (AsList
        (SetResult 'row (SelectRow 'Paths key select))
    ))
)
```

В тестовом кластере корневой SchemeShard имеет идентификатор `72057594046644480`. Проверьте программу и выполните её:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin tablet execute 72057594046644480 --file read-path.mkql --dry-run
{{ ydb-cli }} -e grpc://localhost:2136 admin tablet execute 72057594046644480 --file read-path.mkql
```

## Перезапуск таблетки {#restart}

Команда запрашивает перезапуск указанной таблетки. При успехе CLI не выводит данные.

```bash
{{ ydb-cli }} [global options...] admin tablet restart TABLET_ID [--timeout DURATION]
```

Например, чтобы перезапустить таблетку `72057594046678944` в тестовом кластере, выполните:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 admin tablet restart 72057594046678944
```
