## Работа с конфигурацией

{% note info %}

До версии YDB CLI 2.20.0 команды `{{ ydb-cli }} admin cluster config` имели формат `{{ ydb-cli }} admin config`.

{% endnote %}

В этом разделе приведены команды для работы с [конфигурацией кластера](../../reference/configuration/index.md) {{ ydb-short-name }}.

{% include [experimental-config](commands/_includes/experimental-config.md) %}

В примерах [профиль](profile/index.md) `cluster` задаёт подключение к корневому домену `/Root`.

- Применение конфигурации `dynconfig.yaml` на кластер:

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config replace -f dynconfig.yaml
    ```

- Проверка возможности применения конфигурации `dynconfig.yaml` на кластер (проверить все валидаторы, версия конфигурации в YAML-файле должна быть выше на 1, чем версия конфигурации кластера, имя кластера должно совпадать):

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config replace -f dynconfig.yaml --dry-run
    ```

- Применение конфигурации `dynconfig.yaml` на кластер, игнорируя проверку версий и кластера (версия и кластер всё равно будут перезаписаны на корректные):

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config replace -f dynconfig.yaml --force
    ```

- Получение основной конфигурации кластера:

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config fetch
    ```

- Генерация всех возможных конечных конфигураций для `dynconfig.yaml`:

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config resolve --all -f dynconfig.yaml
    ```

- Генерация конечной конфигурации для `dynconfig.yaml` при лейблах `tenant=/Root/test` и `canary=true`:

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config resolve -f dynconfig.yaml --label tenant=/Root/test --label canary=true
    ```

- Генерация конечной конфигурации для `dynconfig.yaml` для лейблов с узла 100:

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config resolve -f dynconfig.yaml --node-id 100
    ```

    Параметр `--node-id` требует флага `enable_get_node_labels` на сервере. По умолчанию флаг выключен. Чтобы задать метки вручную, используйте `--label` без `--node-id`. При указании `--node-id` команда игнорирует все метки из `--label`. [Как проверить доступность](../configuration/feature_flags.md#check-availability).

- Генерация файла динамической конфигурации на основе статической конфигурации на кластере:

    ```bash
    {{ ydb-cli }} -p cluster admin cluster config generate
    ```

- Инициализация директории с конфигурацией, используя путь до конфигурационного файла:

    ```bash
    {{ ydb-cli }} admin node config init --config-dir <путь до директории> --from-config <путь до файла конфигурации>
    ```

- Инициализация директории с конфигурацией, используя конфигурацию на кластере:

    ```bash
    {{ ydb-cli }} admin node config init --config-dir <путь до директории> --seed-node <эндпоинт узла кластера>
    ```

## Работа с временной конфигурацией

В этом разделе перечислены команды, которые используются для работы с [временной конфигурацией](../../devops/configuration-management/configuration-v1/dynamic-config-volatile-config.md).

{% include [experimental-commands](commands/_includes/experimental-commands.md) %}

- Получение всех временных конфигураций кластера:

    ```bash
    {{ ydb-cli }} -p cluster admin volatile-config fetch --all --output-directory <dir>
    ```

- Получение временной конфигурации с id 1 с кластера:

    ```bash
    {{ ydb-cli }} -p cluster admin volatile-config fetch --id 1
    ```

- Применение временной конфигурации `volatile.yaml` на кластер:

    ```bash
    {{ ydb-cli }} -p cluster admin volatile-config add -f volatile.yaml
    ```

- Удаление временной конфигурации с id 1 и 3 на кластере:

    ```bash
    {{ ydb-cli }} -p cluster admin volatile-config drop --id 1 --id 3
    ```

- Удаление всех временных конфигураций на кластере:

    ```bash
    {{ ydb-cli }} -p cluster admin volatile-config drop --all
    ```

## Параметры

- `-f`, `--filename FILE`: прочитать файл конфигурации. Для `replace` укажите `-`, чтобы прочитать конфигурацию из стандартного ввода.
- `--directory DIR`: для `resolve` прочитать основную конфигурацию `dynconfig.yaml` и временные конфигурации `volatile_*.yaml` из одного каталога.
- `--output-directory DIR`: записать результат в указанный каталог.
- `--strip-metadata`: исключить поле `metadata` из вывода.
- `--all`: в `config resolve` вычислить конфигурацию для всех сочетаний меток; в `volatile-config fetch` или `drop` выбрать все временные конфигурации.
- `--allow-unknown-fields`: разрешить неизвестные поля в конфигурации.

## Сценарии

### Обновить основную конфигурацию кластера

```bash
# Получить конфигурацию кластера
{{ ydb-cli }} -p cluster admin cluster config fetch > dynconfig.yaml
# Отредактировать конфигурацию вашим любимым редактором
vim dynconfig.yaml
# Применить конфигурацию dynconfig.yaml на кластер
{{ ydb-cli }} -p cluster admin cluster config replace -f dynconfig.yaml
```

Пример вывода `replace` без предупреждений:

```text
Status: SUCCESS
```

Снова получите конфигурацию кластера и убедитесь, что изменённые параметры содержат ожидаемые значения:

```bash
{{ ydb-cli }} -p cluster admin cluster config fetch
```

### Посмотреть конфигурацию для определённого набора лейблов

```bash
{{ ydb-cli }} -p cluster admin cluster config resolve --from-cluster --label tenant=/Root/db1 --label canary=true
```

вывод команды:

```yaml
---
label_sets:
- dynamic:
    type: COMMON
    value: true
config:
  actor_system_config:
    use_auto_config: true
    node_type: COMPUTE
    cpu_count: 4
```

### Посмотреть конфигурацию для определённого узла

Параметр `--node-id` требует флага `enable_get_node_labels` на сервере. По умолчанию флаг выключен. Метки можно задать вручную с помощью `--label`. [Как проверить доступность](../configuration/feature_flags.md#check-availability).

```bash
{{ ydb-cli }} -p cluster admin cluster config resolve --from-cluster --node-id <node_id>
```

вывод команды:

```yaml
---
label_sets:
- dynamic:
    type: COMMON
    value: true
config:
  actor_system_config:
    use_auto_config: true
    node_type: COMPUTE
    cpu_count: 4
```

### Сохранить основную и временные конфигурации локально

Для конфигурации V1 сохраните основную конфигурацию в `dynconfig.yaml`, а временные конфигурации в отдельные файлы в том же каталоге:

```bash
mkdir -p configs
{{ ydb-cli }} -p cluster admin cluster config fetch > configs/dynconfig.yaml
{{ ydb-cli }} -p cluster admin volatile-config fetch --all --output-directory configs
ls configs
```

Пример вывода для временной конфигурации версии `1` с идентификатором `1`:

```text
dynconfig.yaml  volatile_1_1.yaml
```

### Посмотреть конечную конфигурацию для определённого узла из сохраненной локально исходной конфигурации

Даже для локальной конфигурации `--node-id` запрашивает метки на сервере. Параметр `--node-id` требует флага `enable_get_node_labels` на сервере. По умолчанию флаг выключен. Метки можно задать вручную с помощью `--label`. [Как проверить доступность](../configuration/feature_flags.md#check-availability).

```bash
{{ ydb-cli }} -p cluster admin cluster config resolve --directory configs --node-id 100
```

вывод команды:

```yaml
---
label_sets:
- dynamic:
    type: COMMON
    value: true
config:
  actor_system_config:
    use_auto_config: true
    node_type: COMPUTE
    cpu_count: 4
```

