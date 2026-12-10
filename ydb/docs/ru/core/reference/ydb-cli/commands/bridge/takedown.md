# admin cluster bridge takedown

{% include [feature_enterprise.md](../../../../_includes/feature_enterprise.md) %}

С помощью команды `admin cluster bridge takedown` можно выполнить [плановое отключение](../../../../concepts/bridge.md#takedown) pile. Если отключается текущий `PRIMARY`, необходимо указать новый `PRIMARY`.

{% include [danger-warning](../_includes/danger-warning.md) %}

Общий вид команды:

```bash
{{ ydb-cli }} [global options...] admin cluster bridge takedown [options...]
```

* `global options` — глобальные параметры.
* `options` — [параметры подкоманды](#options).

Просмотр справки по команде:

```bash
{{ ydb-cli }} admin cluster bridge takedown --help
```

## Параметры подкоманды {#options}

#|
|| Имя | Описание ||
|| `--pile <pile>` | Имя pile, который нужно аккуратно остановить. ||
|| `--new-primary <pile>` | Имя pile, который должен стать новым `PRIMARY`, если отключается текущий `PRIMARY`. ||
|#

## Требования {#requirements}

- Если отключается текущий `PRIMARY`, обязательно укажите `--new-primary` и выберите pile в состоянии `SYNCHRONIZED`.

### Проверка обычного хранения после возврата pile {#ordinary-storage}

Если обычные группы `mirror-3-dc` размещены в нескольких pile, дождитесь завершения репликации VDisk перед отключением следующего pile. Вернувшийся pile может перейти в состояние `SYNCHRONIZED`, пока его обычные VDisk ещё реплицируют данные. Если в этот момент отключить другой pile, число доступных копий записей, подтверждённых во время предыдущего отключения, может уменьшиться.

В корневой базе данных кластера проверьте системные представления [`.sys/ds_groups`](../../../../devops/observability/system-views.md#ds_groups) и [`.sys/ds_vslots`](../../../../devops/observability/system-views.md#ds_vslots):

1. Найдите затронутые обычные группы `mirror-3-dc` в `.sys/ds_groups` по идентификаторам пулов обычного хранения. Сопоставьте поля `GroupId` и `Generation` с полями `GroupId` и `GroupGeneration` в `.sys/ds_vslots`.
2. По топологии кластера определите, каким pile соответствуют значения `NodeId`. Для каждого ожидаемого VDisk этих групп в pile, которые останутся в работе, проверьте `Status = "READY"` и `Replicated = true`. VDisk может сообщать `READY` во время проверки фантомных блобов, поэтому проверяйте также `Replicated`.
3. Отложите отключение, если какой-либо ожидаемый VDisk отсутствует в представлении, его состояние неизвестно или устарело либо репликация ещё продолжается.

## Примеры {#examples}

Вывод `SYNCHRONIZED` pile `pile-b` из кластера:

```bash
{{ ydb-cli }} admin cluster bridge takedown --pile pile-b
```

Вывод `PRIMARY` pile `pile-a` из кластера с переключением pile `pile-b` из состояния `SYNCHRONIZED` в состояние `PRIMARY`:

```bash
{{ ydb-cli }} admin cluster bridge takedown --pile pile-a --new-primary pile-b
```

## Проверка результата {#verify}

Проверьте итоговые состояния pile с помощью команды [list](list.md):

```bash
{{ ydb-cli }} admin cluster bridge list

pile-a: PRIMARY
pile-b: DISCONNECTED
```

Если отключался текущий `PRIMARY` с указанием `--new-primary`, убедитесь, что выбранный pile стал `PRIMARY`:

```bash
{{ ydb-cli }} admin cluster bridge list

pile-a: DISCONNECTED
pile-b: PRIMARY
```
