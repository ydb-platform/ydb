# ydbd client

Встроенный клиент `ydbd client` позволяет выполнять [команды {{ ydb-short-name }} CLI](../ydb-cli/commands.md) без отдельной установки клиента.

В примерах из справки {{ ydb-short-name }} CLI замените `ydb` на `ydbd client`. Указывайте [глобальные параметры клиента](../ydb-cli/commands/global-options.md) сразу после `ydbd client`.

```bash
ydbd client [global options] <command> [command options]
```

- `[global options]` задают [подключение и аутентификацию](../ydb-cli/connect.md). Например, `-e` (`--endpoint`) задаёт адрес, `-d` (`--database`) указывает БД, `-p` (`--profile`) выбирает профиль {{ ydb-short-name }} CLI.
- `<command>` задаёт команду с подкомандами, например [`scheme ls`](../ydb-cli/commands/scheme-ls.md).
- `[command options]` включают опции и аргументы выбранной команды.

Если подкоманда не задана, `ydbd client` запускает интерактивный режим. Справку по встроенному клиенту выводит `ydbd client --help`.

Встроенный клиент поставляется вместе с сервером и не проверяет наличие обновлений. В нём нет команд `version` и `update`. Команда `config completion` для настройки автодополнения в командной оболочке доступна только в отдельном клиенте `ydb`.

Например, для базы данных `/Root/test` на `grpc://localhost:2136` команда ниже выводит содержимое [директории `shop`](../ydb-cli/commands/scheme-cp.md#examples). Опция `-1` выводит по одному имени на строку.

```bash
ydbd client -e grpc://localhost:2136 -d /Root/test scheme ls -1 shop
```

```text
orders
```
