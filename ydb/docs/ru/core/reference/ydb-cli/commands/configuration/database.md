# Конфигурация базы данных

Базам данных одного кластера могут требоваться разные настройки. Например, для базы, в которой выполняются сложные аналитические запросы, может потребоваться увеличить таймаут компиляции запросов.

Администратор кластера может задать настройки для одной базы с помощью [селекторов](../../../../devops/configuration-management/configuration-v2/dynamic-config-selectors.md#selectors-example) в конфигурации кластера (`MainConfig`). В этом случае правила для базы хранятся вместе с общими настройками кластера.

Если настройки одной базы нужно сохранять и восстанавливать независимо от конфигурации кластера, их можно вынести в отдельный YAML-документ `DatabaseConfig`. Команды `admin database config` позволяют [получить](#fetch) и [заменить](#replace) этот документ.

## Какие настройки доступны через admin database config {#settings}

В `DatabaseConfig` можно задать, например, настройки сервиса выполнения запросов (`table_service_config`) и [фича-флаги](../../../configuration/feature_flags.md) (`feature_flags`).

Следующие параметры не входят в `DatabaseConfig` и не меняются при его замене:

Параметр | Как изменить
--- | ---
Квоты на объём данных | Метод `AlterDatabase` в API [CMS](../../../../concepts/glossary.md#cms) или команда [`admin database quotas set`](../admin-database.md#quotas-set)
Количество групп хранения | Метод `AlterDatabase` в API CMS или команды [`admin database storage-units add`](../admin-database.md#storage-units-add) и [`admin database storage-units remove`](../admin-database.md#storage-units-remove)
Ограничения на количество объектов схемы, таблеток и дочерних объектов в директории | Инструкция YQL [`ALTER DATABASE ... SET`](../../../../yql/reference/syntax/alter_database/settings.md)
Владелец базы данных | Инструкция YQL [`ALTER DATABASE ... OWNER TO`](../../../../yql/reference/syntax/alter_database/owner.md)

## Права доступа {#access}

Администратор кластера может читать `DatabaseConfig` любой базы. Если включён флаг `enable_database_admin`, владелец базы получает права администратора этой базы и может читать её конфигурацию. Если база принадлежит группе, эти права получают участники группы.

Для замены `DatabaseConfig` обоим администраторам нужен флаг `database_yaml_config_allowed`. По умолчанию оба флага выключены. [Как проверить доступность](../../../configuration/feature_flags.md#check-availability).

## Как база наследует настройки кластера {#inheritance}

Допустим, администратор кластера задал в `MainConfig` таймаут компиляции запросов 60 секунд и размер кеша 5000 запросов. Фрагмент конфигурации кластера:

```yaml
config:
  table_service_config:
    compile_timeout_ms: 60000
    compile_query_cache_size: 5000
```

Для базы `/Root/analytics` администратор базы данных увеличил таймаут до 90 секунд. Чтобы сохранить остальные настройки секции, он добавил тег [`!inherit`](../../../../devops/configuration-management/configuration-v2/dynamic-config-selectors.md#inherit). После первой записи [`fetch`](#fetch) вернёт такой документ:

```yaml
metadata:
  kind: DatabaseConfig
  database: /Root/analytics
  version: 1
config:
  table_service_config: !inherit
    compile_timeout_ms: 90000
```

Параметр | В `MainConfig` | В `DatabaseConfig` | Результат для `/Root/analytics`
--- | --- | --- | ---
Таймаут компиляции | 60 с | 90 с | 90 с
Размер кеша запросов | 5000 | Не задан | 5000

Если администратор кластера увеличит размер кеша в `MainConfig` до 10 000 запросов, база унаследует новое значение. Таймаут останется равным 90 секундам.

{% note warning %}

Без `!inherit` секция `table_service_config` из `DatabaseConfig` заменит одноимённую секцию `MainConfig` целиком. База не унаследует ни текущий размер кеша, ни его последующие изменения в конфигурации кластера.

{% endnote %}

При вычислении конфигурации для каждого узла сначала применяются настройки кластера, затем настройки базы. Если в `MainConfig` есть правила для отдельных узлов, например по имени хоста, итоговые настройки могут различаться даже на узлах одной базы.

## Подключение {#connection}

Укажите [параметры подключения](../../connect.md): эндпоинт и путь к базе данных (`-e` и `-d`) или [профиль](../../profile/index.md) с этими параметрами (`-p`). Активный профиль по умолчанию не используется.

## Получение конфигурации {#fetch}

При подключении к отдельной базе команда `fetch` (синонимы `get`, `dump`) выводит сохранённый `DatabaseConfig` без унаследованных настроек и без изменения `metadata.version`. В [примере с таймаутом](#inheritance) вы увидите таймаут, но не размер кеша.

Если для базы ещё не создали отдельный `DatabaseConfig`, команда завершится с ненулевым кодом и выведет сообщение:

```text
No config returned.
```

При этом для базы могут действовать индивидуальные настройки, заданные селекторами в `MainConfig`.

При подключении к корню домена команда может вывести вместе с `MainConfig` ещё и `DatabaseConfig` одной из баз. Чтобы получить только конфигурацию кластера, используйте [`admin cluster config fetch`](cluster/fetch.md).

```bash
{{ ydb-cli }} [global options...] admin database config fetch
```

Команда принимает те же параметры, что и `admin cluster config fetch`. Параметры `--v2-internal-state` и `--v2-explicit-sections` не меняют содержимое `DatabaseConfig`. Параметры `--output-directory` и `--strip-metadata` действуют только при переходе на старый API. Чтобы сохранить YAML базы в файл, перенаправьте стандартный вывод.

## Замена конфигурации {#replace}

{% include [database-yaml-config-experimental-warning](../../../../_includes/database-yaml-config-experimental-warning.md) %}

Команда `replace` заменяет весь `DatabaseConfig`, не меняя `MainConfig`. Чтобы сохранить остальные настройки базы, отредактируйте результат [`fetch`](#fetch). При использовании `!inherit` база наследует поля из конфигурации кластера, а не из предыдущей версии `DatabaseConfig`.

В YAML укажите `metadata.kind: DatabaseConfig` и путь к базе в `metadata.database`. Путь должен совпадать с базой подключения. При первой записи укажите `metadata.version: 0`. При последующих изменениях оставьте версию из `fetch`: сервер проверяет её, чтобы не перезаписать одновременные изменения.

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

Команда `resolve` применяет правила выбора настроек по меткам к указанному YAML и выводит результат, не меняя конфигурацию. Она не объединяет `DatabaseConfig` с `MainConfig` и не показывает действующие настройки узла. Опция `--node-id` позволяет подставить метки узла.

{% include [experimental-config](../_includes/experimental-config.md) %}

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
