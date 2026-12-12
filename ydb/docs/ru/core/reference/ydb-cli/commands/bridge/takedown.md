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

Этот раздел относится к обычным группам `mirror-3-dc`, размещённым в нескольких pile в кластере со [смешанными режимами хранения](../../../../concepts/bridge.md#storage-pools). Вернувшийся pile может перейти в состояние `SYNCHRONIZED` до того, как обычные VDisk получат записи, подтверждённые во время отключения. VDisk, которые продолжали работать, после восстановления связи могут по-прежнему сообщать `READY` и `Replicated = true`.

1. Запросите конфигурацию пулов хранения у контроллера командой `ReadStoragePool` на узле кластера. Значение `BoxId`, равное `18446744073709551615`, позволяет получить пулы из всех боксов.

   ```bash
   ydbd admin bs config invoke --proto 'Command { ReadStoragePool { BoxId: 18446744073709551615 } }'
   ```

   В успешном ответе выберите записи `StoragePool` с полем `BridgeMode: false`. Контроллер возвращает сохранённый режим. Имя пула задаёт пользователь, и при смене режима оно сохраняется. Используйте пару значений `BoxId` и `StoragePoolId` каждого пула, чтобы найти его группы `mirror-3-dc` в [`.sys/ds_groups`](../../../../devops/observability/system-views.md#ds_groups).
2. Для наблюдения за репликацией используйте [`.sys/ds_vslots`](../../../../devops/observability/system-views.md#ds_vslots). Сопоставьте `GroupId` и `GroupGeneration` с полями `GroupId` и `Generation` в `.sys/ds_groups`. Представление обновляется периодически, время наблюдения в нём не указано.

   В {{ ydb-short-name }} нет общего способа проверить, что записи, подтверждённые во время конкретного отключения, дошли до вернувшихся VDisk обычных групп. Используйте эксплуатационную процедуру, принятую для вашего кластера, если она позволяет подтвердить завершение репликации для затронутых групп. Если такой процедуры нет или проверка не даёт однозначного результата, отложите отключение.
3. Непосредственно перед отключением запросите на узле кластера текущее размещение групп и состояние VSlot у контроллера хранения:

   ```bash
   ydbd admin bs config invoke --proto 'Command { QueryBaseConfig {} }'
   ```

   В успешном ответе сопоставьте записи `VSlotId` из списка активных слотов каждой группы со слотами текущего поколения. По топологии кластера определите pile для каждого `NodeId`. Исключите отключаемый pile и учитывайте только слоты со значениями `Status = "READY"` и `Ready = true`. Сопоставьте каждый слот с его PDisk по `NodeId` и `PDiskId`. Исключите слоты, у которых `ReadOnly: true` указан у слота или его PDisk. Если `Mirror3dcState = NORMAL` (значение по умолчанию, если поле отсутствует) и все три `FailRealms` в состоянии `INCLUDED`, для кворума записи оставшиеся слоты должны охватывать либо все три области отказа (`FailRealmIdx`) хотя бы с одним доменом отказа (`FailDomainIdx`) в каждой, либо две области отказа хотя бы с двумя разными доменами отказа в каждой. Отложите отключение, если состояние или размещение группы либо состояние слотов неизвестно или если применимый кворум нельзя проверить.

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
