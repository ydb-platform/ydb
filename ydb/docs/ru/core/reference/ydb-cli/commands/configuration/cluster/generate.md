# admin cluster config generate

Команда `admin cluster config generate` готовит [динамическую конфигурацию](../../../../../devops/configuration-management/configuration-v1/dynamic-config.md) кластера на основе статической. Для этого CLI запрашивает у кластера стартовый YAML узла, на котором работает системная таблетка [Console](../../../../../concepts/glossary.md#console).

CLI помещает исходный YAML в секцию `config`, добавляет секцию `metadata` и выводит документ `MainConfig` в стандартный поток вывода. Конфигурация кластера не меняется.

{% include [experimental-command](../../_includes/experimental-command.md) %}

```bash
{{ ydb-cli }} [global options...] admin cluster config generate
```

Укажите [параметры подключения](../../../connect.md) к кластеру. Путь к базе данных можно не указывать. Если используете `-d`, укажите корень домена, например `/Root`.

Если в исходном YAML уже есть секция `metadata`, команда выведет `Startup config is already dynamic` вместо YAML. Чтобы получить текущую конфигурацию кластера, используйте [`admin cluster config fetch`](fetch.md).

## Пример {#examples}

В [примере развёртывания V1](../../../../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v1.md#config) на вкладке `mirror-3-dc-9nodes` статический YAML начинается со строки `static_erasure: mirror-3-dc`. Предположим, что параметры подключения к этому кластеру и учётные данные администратора сохранены в [профиле](../../../profile/index.md) `cluster-admin`.

```bash
{{ ydb-cli }} -p cluster-admin admin cluster config generate
```

В начале результата видно, что `static_erasure` теперь находится в секции `config`:

```yaml
metadata:
  kind: MainConfig
  cluster: ""
  version: 0
config:
  static_erasure: mirror-3-dc
```

При [миграции на V2](../../../../../devops/configuration-management/migration/migration-to-v2.md) используйте `generate`, только если в кластере ещё нет динамической конфигурации. Для перехода на V2 полученный YAML нужно дополнить и применить по инструкции.
