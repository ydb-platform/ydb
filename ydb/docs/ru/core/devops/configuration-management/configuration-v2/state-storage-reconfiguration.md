# Конфигурирование подсистем распространения метаданных State Storage, Board, Scheme Board

Эта инструкция описывает, как изменить [конфигурацию подсистем распространения метаданных](../../../reference/configuration/domains_config.md#domains-state) в кластере {{ ydb-short-name }} с единым файлом `config.yaml`. К этим подсистемам относятся [State Storage](../../../concepts/glossary.md#state-storage), [Board](../../../concepts/glossary.md#board) и [Scheme Board](../../../concepts/glossary.md#scheme-board).

В конфигурации V2 [SelfHeal подсистем распространения метаданных](../../concepts/selfheal-metadata-distribution.md) переносит и добавляет реплики при изменениях топологии кластера. При штатном изменении топологии SelfHeal можно оставить включённым. Чтобы отключить SelfHeal для всех подсистем, установите `cms_config.sentinel_config.state_storage_self_heal_config.enable` в `false`. Перед [откатом на версию без выбора по номеру кольца](#ring-index-rollback) приостановите автоматическое управление затронутыми подсистемами.

{% include [warning-configuration-error](../configuration-v1/_includes/warning-configuration-error.md) %}

В примерах замените `[global options...]` на параметры подключения к кластеру, например `-e grpc://localhost:2135`.

1. [Получите конфигурацию](../../../reference/ydb-cli/commands/configuration/cluster/fetch.md) перед каждым изменением. Параметр `--v2-explicit-sections` добавляет в `domains_config` действующие группы каждой подсистемы.

   ```bash
   ydb [global options...] admin cluster config fetch --v2-explicit-sections > config.yaml
   ```

2. Измените секцию `domains_config` в файле `config.yaml` по [правилам конфигурирования](#metadata-subsystems-reconfig-rules).

3. [Примените конфигурацию](../../../reference/ydb-cli/commands/configuration/cluster/replace.md) и [проверьте результат](#verify-result).

   ```bash
   ydb [global options...] admin cluster config replace -f config.yaml
   ```

## Правила конфигурирования State Storage {#metadata-subsystems-reconfig-rules}

Перечисленные ниже правила применяются к [`state_storage`](../../../reference/configuration/domains_config.md#domains-state) и к раздельным полям `explicit_state_storage_config`, `explicit_state_storage_board_config`, `explicit_scheme_board_config` в секции [`domains_config`](../../../reference/configuration/domains_config.md) файла `config.yaml` (см. [Конфигурация State Storage](../../../reference/configuration/domains_config.md#domains-state)). Ключи `explicit_*` соответствуют по отдельности [State Storage](../../../concepts/glossary.md#state-storage), [Board](../../../concepts/glossary.md#board) и [Scheme Board](../../../concepts/glossary.md#scheme-board).

В каждом элементе `ring_groups` можно задать список колец `ring`. Если вместо него указать список `node`, каждый узел образует отдельное кольцо с одной репликой. Выбор внутри кольца имеет значение, когда в нём несколько реплик.

По умолчанию [выбор реплики в кольце](../../../contributor/metadata-distribution.md#ring-definition) зависит от ключа записи. Оба параметра выбора по умолчанию равны `false`.

- Если в отдельном элементе `ring` указать `use_ring_specific_node_selection: true`, хеш учитывает упорядоченный список идентификаторов реплик этого кольца.
- В элементе `ring_groups` параметр `use_ring_index_for_node_selection: true` задаёт выбор по ключу записи и номеру кольца в группе, начиная с нуля. Он действует на все кольца группы и имеет приоритет над настройками отдельных колец. Перед включением [проверьте поддержку на всех узлах](#ring-index-compatibility).

### Миграция группы колец {#ring-group-migration}

Меняйте режим выбора реплик через замену группы. Подберите узлы новой группы с учётом модели отказа. Если группы используют общие узлы, задайте новой группе уникальный `ring_group_actor_id_offset`, чтобы идентификаторы реплик не совпадали.

Добавлять и удалять можно только группы с `write_only: true`. Такая группа принимает записи и не обслуживает чтение. Первой в списке оставляйте группу, которая обслуживала чтение и в предыдущей конфигурации.

Применяйте каждое изменение отдельно. Между шагами выдерживайте паузу не менее одной минуты и [проверяйте распространение конфигурации](#verify-result).

1. Добавьте новую группу в конец списка с `write_only: true`.
2. [Проверьте синхронизацию](#check-sync) и снимите флаг `write_only` с новой группы. Теперь обе группы обслуживают чтение.
3. Переместите новую группу в начало списка и установите `write_only: true` для старой группы.
4. Удалите старую группу.

## Пример

  Рассмотрим на примере текущей конфигурации:

  ```yaml
  config:
    domains_config:
      explicit_scheme_board_config:
        ring:
          nto_select: 5
          node: [1,2,3,4,5,6,7,8]
  ```

  и целевой конфигурации:

  ```yaml
  config:
    domains_config:
      explicit_scheme_board_config:
        ring:
          nto_select: 5
          node: [10,20,30,40,5,6,7,8]
  ```

  Мы хотим перенести часть реплик на другие узлы кластера.

**Шаг 1**
В списке [`ring_groups`](../../../reference/configuration/domains_config.md#domains-state) оставьте текущую группу первой. Добавьте целевую группу с `write_only: true`. Обе группы используют узлы 5, 6, 7 и 8, поэтому для новой группы задайте [`ring_group_actor_id_offset: 1`](#ring-group-migration).

```yaml
config:
  domains_config:
    explicit_scheme_board_config:
      ring_groups:
        - nto_select: 5
          node: [1,2,3,4,5,6,7,8]
        - nto_select: 5
          node: [10,20,30,40,5,6,7,8]
          write_only: true
          ring_group_actor_id_offset: 1
```

**Шаг 2**
После [проверки синхронизации](#check-sync) снимите флаг `write_only` с новой группы.

```yaml
config:
  domains_config:
    explicit_scheme_board_config:
      ring_groups:
        - nto_select: 5
          node: [1,2,3,4,5,6,7,8]
        - nto_select: 5
          node: [10,20,30,40,5,6,7,8]
          ring_group_actor_id_offset: 1
```

**Шаг 3**
Переместите новую группу в начало списка. Установите `write_only: true` для старой группы.

```yaml
config:
  domains_config:
    explicit_scheme_board_config:
      ring_groups:
        - nto_select: 5
          node: [10,20,30,40,5,6,7,8]
          ring_group_actor_id_offset: 1
        - nto_select: 5
          node: [1,2,3,4,5,6,7,8]
          write_only: true
```

**Шаг 4**
Применяем на кластере целевую конфигурацию:

```yaml
config:
  domains_config:
    explicit_scheme_board_config:
      ring_groups:
        - nto_select: 5
          node: [10,20,30,40,5,6,7,8]
          ring_group_actor_id_offset: 1
```

## Проверка результата {#verify-result}

После каждого изменения проверьте, что узлы получили нужную конфигурацию. Откройте `/actors/nodewarden?page=distconf&json=1` на порту мониторинга каждого узла (по умолчанию `8765`). Поле `self_node_id` указывает, какой узел ответил.

1. Найдите корневой узел по непустому полю `scepter`. Дождитесь `root_state: RELAX` и совпадения `generation` и `fingerprint` в `configs.effective` и `configs.committed` на этом узле. В этот момент нет активной операции изменения конфигурации. Между шагами SelfHeal это состояние тоже возможно.
2. Запишите оба значения. Выполните `ydb [global options...] admin cluster config fetch --v2-explicit-sections` и сверьте состав групп и их параметры в `domains_config` с ожидаемыми для текущего шага.
3. На каждом статическом и динамическом узле сравните оба поля `configs.effective` с ранее записанными значениями. Повторно проверьте корневой узел. Если корневой узел или конфигурация изменились, повторите проверку с начала. Если узел недоступен, поля отсутствуют или значения расходятся, отложите следующий шаг.

Совпадение этих полей подтверждает получение конфигурации локальными службами Distributed Config Keeper. Обновление локального прокси и синхронизация данных реплик выполняются отдельно.

### Проверка синхронизации новой группы {#check-sync}

Перед снятием `write_only` с новой группы подтвердите по принятой в кластере процедуре, что её реплики получили актуальные данные подсистемы. В {{ ydb-short-name }} нет единого индикатора завершения синхронизации для всех трёх подсистем. Пауза в одну минуту, наличие реплик в [`CMS`](../../../reference/ydb-ui/index.md) и совпадение конфигураций на узлах этого не гарантируют. Если подтвердить синхронизацию нельзя, приостановите миграцию. Не переключайте чтение и не удаляйте группы.

## Проверка поддержки выбора по номеру кольца {#ring-index-compatibility}

{% include [state-storage-ring-index-experimental-warning](../../../_includes/state-storage-ring-index-experimental-warning.md) %}

Для выбора по номеру кольца требуется серверная сборка, которая включает [реализацию алгоритма и его поддержку в SelfHeal](https://github.com/ydb-platform/ydb/pull/61733). В репозитории {{ ydb-short-name }} с актуальными тегами релизов команда `git tag --contains 9b32a13904083007ce2c7dfc198c18ec5e356d06` покажет теги, содержащие это изменение. Если изменение перенесено в сборку отдельно, проверьте его наличие в исходном коде этой сборки.

Перед включением [флага `enable_state_storage_self_heal_ring_index_selection`](../../../contributor/metadata-distribution.md#self-heal) или ручной установкой `use_ring_index_for_node_selection` откройте [страницу Nodes в мониторинге](../../deployment-options/manual/update-executable.md#upgrade_check). Убедитесь, что на каждом статическом и динамическом узле работает сборка с поддержкой выбора по номеру кольца. Проверьте также образы и пакеты, из которых запускаются новые узлы и узлы на замену.

## Откат на версию без выбора по номеру кольца {#ring-index-rollback}

Выполните эти шаги, пока на всех узлах ещё работает версия с поддержкой выбора по номеру кольца.

1. Получите свежий `config.yaml` командой `ydb [global options...] admin cluster config fetch > config.yaml`. В секции [`feature_flags`](../../../reference/configuration/feature_flags.md#configuration) установите `enable_state_storage_self_heal_ring_index_selection: false`. В секции `self_management_config` установите в `false` [параметр автоматического управления](../../concepts/selfheal-metadata-distribution.md#automatic-management) каждой затронутой подсистемы. Для State Storage используйте `automatic_state_storage_management`, для Board `automatic_state_storage_board_management`, для Scheme Board `automatic_scheme_board_management`. Примените изменения командой [`ydb admin cluster config replace`](../../../reference/ydb-cli/commands/configuration/cluster/replace.md) с параметром `-f config.yaml`.
2. После успешного применения [проверьте конфигурацию](#verify-result). Убедитесь, что в полученной конфигурации все изменённые параметры равны `false`. После отключения автоматического управления SelfHeal пропускает оставшиеся шаги для этих подсистем. Уже принятый шаг мог оставить две группы, в том числе группу с `write_only: true`. Продолжайте с зафиксированного этапа миграции. Если не удаётся определить, какая группа обслуживает чтение и какую нужно заменить, отложите откат.
3. Для каждой группы с `use_ring_index_for_node_selection: true` выполните [миграцию группы колец](#ring-group-migration). В новой группе не указывайте `use_ring_index_for_node_selection`. Группу, уже переведённую в режим `write_only` для удаления, удаляйте только после [проверки синхронизации новой группы](#check-sync).
4. После удаления старых групп [повторите проверку на всех узлах](#verify-result). В секции `domains_config` проверьте `explicit_state_storage_config`, `explicit_state_storage_board_config` и `explicit_scheme_board_config`. Просмотрите все элементы `ring_groups`, включая группы с `write_only`. Если вместо `ring_groups` подсистема хранит единственную группу в поле `ring`, проверьте и её. Начинайте последовательный откат, только если во всех группах `use_ring_index_for_node_selection` отсутствует или равен `false` и все узлы получили итоговую конфигурацию.
