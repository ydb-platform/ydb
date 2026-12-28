# Конфигурация базы данных

Команды `admin database config` позволяют получить и заменить YAML-конфигурацию базы данных. Подкоманды `generate` и `version` возвращают сведения о кластере, а не об отдельной базе.

{% include [experimental-config](../_includes/experimental-config.md) %}

Укажите [параметры подключения](../../connect.md): эндпоинт и путь к базе данных (`-e` и `-d`) или [профиль](../../profile/index.md) с этими параметрами (`-p`). Активный профиль по умолчанию не используется.

## Получение конфигурации {#fetch}

Команда `fetch` (синонимы `get`, `dump`) выводит YAML-документ `DatabaseConfig`, сохранённый для этой базы, без изменения поля `metadata.version`. В него не добавляются настройки, унаследованные от кластера. Если у базы нет отдельной конфигурации, команда завершается с ошибкой.

При подключении к корню домена команда может вывести вместе с `MainConfig` ещё и `DatabaseConfig` одной из баз. Чтобы получить только конфигурацию кластера, используйте [`admin cluster config fetch`](cluster/fetch.md).

```bash
{{ ydb-cli }} [global options...] admin database config fetch
```

Команда принимает те же параметры, что и `admin cluster config fetch`. Параметры `--v2-internal-state` и `--v2-explicit-sections` не меняют содержимое `DatabaseConfig`. Параметры `--output-directory` и `--strip-metadata` действуют только при переходе на старый API. Чтобы сохранить YAML базы в файл, перенаправьте стандартный вывод.

## Замена конфигурации {#replace}

{% include [database-yaml-config-experimental-warning](../../../../_includes/database-yaml-config-experimental-warning.md) %}

Для замены конфигурации базы данных нужен флаг `database_yaml_config_allowed`. [Как проверить доступность](../../../configuration/feature_flags.md#check-availability).

Команда `replace` целиком заменяет `DatabaseConfig` этой базы. Конфигурация кластера `MainConfig` не меняется. В YAML укажите `metadata.kind: DatabaseConfig` и путь к базе в `metadata.database`. Путь должен совпадать с базой подключения. При редактировании результата [fetch](#fetch) оставьте `metadata.version` без изменений: сервер проверяет версию, чтобы не потерять одновременные изменения.

Перед заменой конфигурации базы данных команда запрашивает подтверждение. Чтобы пропустить запрос, используйте [глобальную опцию](../global-options.md) `-y` (`--assume-yes`).

```bash
{{ ydb-cli }} [global options...] admin database config replace -f FILE [options...]
```

Параметр | Описание
--- | ---
`-f`, `--filename` | Обязательный путь к YAML-файлу. Значение `-` означает чтение из стандартного ввода.
`--ignore-local-validation` | Пропустить проверку в CLI. Серверные проверки сохраняются.
`--force` | Пропустить проверку версии и серверную проверку содержимого конфигурации. Это может привести к перезаписи чужих изменений или сохранению некорректной конфигурации.

После замены выполните [`admin database config fetch`](#fetch) с теми же параметрами подключения. В полученном YAML проверьте, что `metadata.database` указывает на нужную базу, а изменённые параметры содержат ожидаемые значения.

## Вычисление конфигурации {#resolve}

Команда `resolve` применяет правила выбора настроек по меткам и выводит результат в YAML. Она не изменяет конфигурацию.

```bash
{{ ydb-cli }} [global options...] admin database config resolve [options...]
```

Выберите ровно один источник: `-f FILE` (`--filename FILE`) для YAML-файла, `--directory DIR` для каталога с `dynconfig.yaml` и временными конфигурациями `volatile_*.yaml` или `--from-cluster` для получения конфигурации с сервера.

Параметр | Описание
--- | ---
`--label NAME=VALUE` | Задать метку. Параметр можно повторять.
`--node-id ID` | Использовать метки узла вместо всех меток, заданных через `--label`. Даже для локального файла команда запрашивает метки на сервере. Для этого нужен флаг `enable_get_node_labels`, по умолчанию он выключен. Если флаг выключен, используйте `--label` без `--node-id`. [Как проверить доступность](../../../configuration/feature_flags.md#check-availability).
`--all` | Вычислить все сочетания меток. Несовместим с `--label` и `--node-id`.
`--remote-resolve` | Выполнить вычисление на сервере вместо CLI.
`--skip-volatile` | Не добавлять временные конфигурации при локальном вычислении.
`--output-directory DIR` | Записать результаты в файлы в указанном каталоге вместо стандартного вывода.

## Генерация конфигурации кластера {#generate}

Команда `generate` готовит конфигурацию всего кластера (`MainConfig`), даже если вы подключились к отдельной базе. Исходные данные берутся из стартового YAML узла, на котором работает [Console](../../../../concepts/glossary.md#console). Результат тот же, что у [`admin cluster config generate`](cluster/generate.md#examples).

Если в исходном YAML уже есть секция `metadata`, команда выводит `Startup config is already dynamic` вместо YAML.

```bash
{{ ydb-cli }} [global options...] admin database config generate
```

Чтобы отредактировать настройки отдельной базы, используйте результат [`admin database config fetch`](#fetch). Для [замены конфигурации базы](#replace) нужен `DatabaseConfig`, а не `MainConfig`.

## Версии конфигурации на узлах {#version}

Команда `version` показывает версии конфигурации на всех узлах кластера. Путь базы данных не ограничивает список узлов. Параметры `--list-nodes` и `--format` и формат результата описаны в справке по [admin cluster config version](cluster/version.md).

```bash
{{ ydb-cli }} [global options...] admin database config version [--list-nodes] [--format FORMAT]
```
