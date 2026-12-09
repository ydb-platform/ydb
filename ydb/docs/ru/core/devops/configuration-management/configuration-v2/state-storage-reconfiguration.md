# Конфигурирование подсистем распространения метаданных State Storage, Board, Scheme Board

Применяется если нужно изменить [конфигурацию подсистем распространения метаданных](../../../reference/configuration/domains_config.md#domains-state) состоящую из [State Storage](../../../concepts/glossary.md#state-storage), [Board](../../../concepts/glossary.md#board), [Scheme Board](../../../concepts/glossary.md#scheme-board), на кластере {{ ydb-short-name }}.

В конфигурации V2 [SelfHeal подсистем распространения метаданных](../../concepts/selfheal-metadata-distribution.md) переносит и добавляет реплики при изменениях топологии кластера. При штатном изменении топологии SelfHeal можно оставить включённым, поскольку конфигурация, переданная командой `ydb admin cluster config replace`, применяется до следующей автоматической реконфигурации. Чтобы отключить SelfHeal для всех подсистем, установите `state_storage_self_heal_config.enable` в `false`. Перед [откатом на версию без выбора по номеру кольца](#ring-index-rollback) приостановите автоматическое управление затронутыми подсистемами.

{% include [warning-configuration-error](../configuration-v1/_includes/warning-configuration-error.md) %}

Для ручного изменения конфигурации State Storage в кластере {{ ydb-short-name }} необходимо выполнить следующие шаги.

1. Получить текущую конфигурацию кластера с помощью команды [ydb admin cluster config fetch](../../../reference/ydb-cli/commands/configuration/cluster/fetch.md):

  ```bash
    ydb [global options...] admin cluster config fetch --v2-internal-state > config.yaml
  ```

  В результате выполнения данной команды текущая конфигурация будет сохранена в файле `config.yaml`

2. Внести требуемые изменения в секции `domains_config` конфигурационного файла `config.yaml`:
    Правила изменения секции `domains_config` см. в разделе [Правила конфигурирования State Storage](#metadata-subsystems-reconfig-rules).

3. Применить новую конфигурацию кластера с помощью [ydb admin cluster config replace](../../../reference/ydb-cli/commands/configuration/cluster/replace.md):

  ```bash
  ydb [global options...] admin cluster config replace -f config.yaml
  ```

## Правила конфигурирования State Storage {#metadata-subsystems-reconfig-rules}

  Перечисленные ниже правила применяются к [`state_storage`](../../../reference/configuration/domains_config.md#domains-state) и к раздельным полям `explicit_state_storage_config`, `explicit_state_storage_board_config`, `explicit_scheme_board_config` в секции [`domains_config`](../../../reference/configuration/domains_config.md) файла `config.yaml` (см. [Конфигурация State Storage](../../../reference/configuration/domains_config.md#domains-state)). Ключи `explicit_*` соответствуют по отдельности [State Storage](../../../concepts/glossary.md#state-storage), [Board](../../../concepts/glossary.md#board) и [Scheme Board](../../../concepts/glossary.md#scheme-board).

  Под кольцом в конфигурации понимается блок `ring` внутри элемента списка `ring_groups` (см. Конфигурация State Storage).

  Изменение конфигурации производится в несколько шагов. Сначала добавляется новая группа колец, состоящая из правильно выбранных узлов (в соответствии с моделью отказа), а затем старая группа колец удаляется.

  Чтобы избежать недоступности кластера, удаление и добавление групп колец выполняйте строго в последовательности шагов, описанной ниже.

  1. Чтобы изменить конфигурацию подсистем распространения метаданных без недоступности кластера необходимо производить это путем добавления и удаления групп колец.
  1. Добавлять и удалять можно только группы колец с параметром `WriteOnly: true`.
  1. В новой конфигурации всегда должна присутствовать хотя бы одна группа колец из предыдущей конфигурации без параметра `WriteOnly`. Такая группа колец должна идти первой в списке.
  1. Если в разных группах колец используются одни и те же узлы кластера, добавьте параметр `ring_group_actor_id_offset:1` к группе колец. Значение должно быть уникальным среди групп колец.

     Этот параметр сделает уникальными идентификаторы реплик в данной группе колец, они не будут совпадать с идентификаторами из других групп, и это позволит разместить на одном узле кластера несколько реплик одного типа.
  1. Переход к новой конфигурации выполняется за 4 последовательных шага. На каждом шаге подготавливается новая конфигурация и применяется к кластеру.

     Только что созданные или готовые к удалению группы колец помечаются флагом `WriteOnly: true`. Это необходимо, чтобы запросы на чтение обрабатывались уже развернутой группой колец, пока новая конфигурация распространится на необходимое количество узлов, создадутся новые реплики или удалятся старые.

     Поэтому между шагами необходимо делать паузу как минимум в `1 минуту`.

     - Добавляем новую группу колец с параметром `WriteOnly: true` соответствующую целевой конфигурации.
     - Снимаем флаг `WriteOnly`.
     - Выставляем флаг `WriteOnly: true` на группу колец соответствующую старой конфигурации, новую группу колец переносим в начало списка групп колец.
     - Удаляем старую группу колец.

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
На первом шаге подготовьте [`ring_groups`](../../../reference/configuration/domains_config.md#domains-state), следуя [правилам конфигурирования](#metadata-subsystems-reconfig-rules): первая группа колец совпадает с **текущей** конфигурацией из листингов выше, вторая — с **целевой** и помечена `WriteOnly: true`. Параметр `ring_group_actor_id_offset` указывайте так, как описано в тех же правилах, если наборы узлов у групп совпадают.

```yaml
config:
  domains_config:
    explicit_scheme_board_config:
      ring_groups:
        - ring:
          nto_select: 5
          node: [1,2,3,4,5,6,7,8]
        - ring:
          nto_select: 5
          node: [10,20,30,40,5,6,7,8]
          write_only: true
          ring_group_actor_id_offset: 1
```

**Шаг 2**
Снимаем флаг `WriteOnly`.

```yaml
config:
  domains_config:
    explicit_scheme_board_config:
      ring_groups:
        - ring:
          nto_select: 5
          node: [1,2,3,4,5,6,7,8]
        - ring:
          nto_select: 5
          node: [10,20,30,40,5,6,7,8]
          ring_group_actor_id_offset: 1
```

**Шаг 3**
Делаем новую группу колец первой в списке. На старую конфигурацию выставляем флаг `WriteOnly: true`

```yaml
config:
  domains_config:
    explicit_scheme_board_config:
      ring_groups:
        - ring:
          nto_select: 5
          node: [10,20,30,40,5,6,7,8]
          ring_group_actor_id_offset: 1
        - ring:
          nto_select: 5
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
        - ring:
          nto_select: 5
          node: [10,20,30,40,5,6,7,8]
          ring_group_actor_id_offset: 1
```

## Проверка результата {#verify-result}

Проверить, что изменения применились, можно в разделе `CMS` в [{{ ydb-ui-name }}](../../../reference/ydb-ui/index.md) кластера (доступен на порту 8765): перейдите на вкладку `Tablets` и убедитесь по репликам таблеток подсистем метаданных, что конфигурация подхватилась.

## Проверка поддержки выбора по номеру кольца {#ring-index-compatibility}

Для выбора по номеру кольца требуется серверная сборка, которая включает [реализацию алгоритма и его поддержку в SelfHeal](https://github.com/ydb-platform/ydb/pull/61733). В репозитории {{ ydb-short-name }} с актуальными тегами релизов команда `git tag --contains 9b32a13904083007ce2c7dfc198c18ec5e356d06` покажет теги, содержащие это изменение. Если изменение перенесено в сборку отдельно, проверьте его наличие в исходном коде этой сборки.

Перед включением `EnableStateStorageSelfHealRingIndexSelection` или ручной установкой `use_ring_index_for_node_selection` откройте [страницу Nodes в мониторинге](../../deployment-options/manual/update-executable.md#upgrade_check). Убедитесь, что на каждом статическом и динамическом узле работает сборка с поддержкой выбора по номеру кольца. Проверьте также образы и пакеты, из которых запускаются новые узлы и узлы на замену.

## Откат на версию без выбора по номеру кольца {#ring-index-rollback}

Выполните эти шаги, пока на всех узлах ещё работает версия с поддержкой выбора по номеру кольца.

1. Выключите `EnableStateStorageSelfHealRingIndexSelection`. В секции `self_management_config` установите в `false` [параметр автоматического управления](../../concepts/selfheal-metadata-distribution.md#automatic-management) каждой затронутой подсистемы. Используйте `automatic_state_storage_management` для State Storage, `automatic_state_storage_board_management` для Board и `automatic_scheme_board_management` для Scheme Board. Дождитесь завершения уже запущенного шага реконфигурации SelfHeal.
2. Для каждой затронутой группы выполните [миграцию групп колец](#metadata-subsystems-reconfig-rules). В конфигурации новой группы опустите `use_ring_index_for_node_selection`. Если группы используют общие узлы, задайте для новой группы отдельный `ring_group_actor_id_offset`. Дождитесь синхронизации, переведите чтение на новую группу и удалите старую.
3. Получите действующую конфигурацию командой `ydb admin cluster config fetch --v2-internal-state`. В секции `domains_config` проверьте `explicit_state_storage_config`, `explicit_state_storage_board_config` и `explicit_scheme_board_config`. В каждой группе колец, включая группы с `write_only`, параметр `use_ring_index_for_node_selection` должен отсутствовать или иметь значение `false`. Начинайте последовательный откат, когда итоговая конфигурация распространится на все узлы.
