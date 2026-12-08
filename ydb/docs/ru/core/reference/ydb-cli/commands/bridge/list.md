# admin cluster bridge list

{% include [feature_enterprise.md](../../../../_includes/feature_enterprise.md) %}

С помощью команды `admin cluster bridge list` можно вывести состояния pile, ход преобразования и отката кластера, выполняющиеся операции с pile, а также состояние синхронизации баз данных и групп хранения в [режиме bridge](../../../../concepts/bridge.md). Эта команда только читает состояние и не запрашивает подтверждение.

Общий вид команды:

```bash
{{ ydb-cli }} [global options...] admin cluster bridge list [piles|databases|groups] [options...]
```

- `global options` — [глобальные параметры](../global-options.md) CLI;
- `piles|databases|groups` — [представление](#views), по умолчанию `piles`;
- `options` — [параметры подкоманды](#options).

Просмотр справки по команде:

```bash
{{ ydb-cli }} admin cluster bridge list --help
```

## Параметры подкоманды {#options}

#|
|| Имя | Описание ||
|| `--format <pretty, json, csv>` | Формат вывода. Допустимые значения: `pretty`, `json`, `csv`. Значение по умолчанию: `pretty`. ||
|| `-A`, `--all` | Показать все колонки или идентификаторы узлов до конвертации и после отката хранилища. ||
|| `--columns <имя,...>` | Выбрать колонки в указанном порядке для `pretty` или `csv`. Список имён доступен в справке `list -hh`. Несовместимо с `-A` и `--detailed`. ||
|| `--detailed` | Алиас для `--all`. ||
|| `--pile <name>` | Показать только указанный pile. Допускается пустое имя. ||
|| `--database-path <path>` | Только для `databases` и `groups`: выбрать базу данных по абсолютному пути. Для serverless-базы данных выбирается её коммунальное хранилище. ||
|| `--not-synced` | Только для `databases` и `groups`: показать только незавершённую требуемую синхронизацию, включая неизвестные состояния. ||
|| `--mode <mode>` | Только для `databases`: фильтр по режиму хранения (`bridged`, `non-bridged` или `mixed`). `ordinary` — алиас для `non-bridged`. ||
|| `--pool <name>` | Только для `groups`: выбрать пул хранения с уникальным именем. Несовместимо с `--database-path` и `--pool-id`. ||
|| `--pool-id <box:pool>` | Только для `groups`: выбрать пул хранения по идентификаторам `BOX:POOL`. Несовместимо с `--database-path` и `--pool`. ||
|#

## Представления {#views}

### piles {#piles}

Состояние каждого pile, ход преобразования или отката и ожидающие операции с pile. Это представление используется по умолчанию. По умолчанию представление запрашивает сводку синхронизации баз данных во всех форматах. Для чтения сводки нужны права администратора. `DatabasesSync` показывает число синхронизированных баз данных из общего числа учтённых. Если сводку прочитать не удалось, команда выводит доступное состояние пайлов и возвращает ненулевой код. В Bridge-кластере для чтения только состояния пайлов с обычными правами укажите `--columns Pile,PileState`.

### databases {#databases}

Режим хранения и сводка синхронизации групп для каждой базы данных и pile. Режим `mixed` означает, что у базы данных есть как обычные пулы хранения, так и пулы в режиме bridge. В таблице видна последняя ошибка. `-A` добавляет пулы, счётчики синхронизации и время ошибки. Состояния вывода и критерии завершения описаны в разделе [Проверка переключения режима хранения](../../../../devops/deployment-options/manual/bridge-management.md#verify-database-mode).

### groups {#groups}

Состояние синхронизации частей групп хранения по pile. В таблице видны фаза синхронизации и последняя ошибка. `-A` добавляет идентификаторы физических групп и пулов и время ошибки. Состояния вывода и критерии завершения описаны в разделе [Проверка переключения режима хранения](../../../../devops/deployment-options/manual/bridge-management.md#verify-database-mode).

## Примеры {#examples}

Вывести список pile в человекочитаемом формате:

```bash
{{ ydb-cli }} admin cluster bridge list
```

```text
┌────────┬──────────────┬───────────────┬──────────────────┬───────────┐
│ Pile   │ PileState    │ DatabasesSync │ CurrentOperation │ LastError │
├────────┼──────────────┼───────────────┼──────────────────┼───────────┤
│ pile-a │ PRIMARY      │ 3/3           │ —                │ —         │
│ pile-b │ SYNCHRONIZED │ 2/3           │ —                │ —         │
└────────┴──────────────┴───────────────┴──────────────────┴───────────┘

Generation: 4
```

Во время конвертации под таблицей появляется `Conversion: storage in progress; piles cannot be provisioned yet`. Во время [отката](rollback.md) там отображается `Rollback: storage in progress`. После отката хранилища команда выводит `Cluster mode: non-bridged` и сообщает об узлах, на которых остался `bridge_config`.

При подготовке или удалении пайла в колонке `CurrentOperation` видно `provision-pile` или `destroy-pile`. Ошибка последней попытки отображается в `LastError`.

Вывести состояние в формате JSON. Здесь показаны базовые поля. Полный ответ также содержит `synchronization_summary`.

```bash
{{ ydb-cli }} admin cluster bridge list --format json
```

```json
{
  "generation": 4,
  "piles": [
    {
      "pile_name": "pile-a",
      "state": "PRIMARY"
    },
    {
      "pile_name": "pile-b",
      "state": "SYNCHRONIZED"
    }
  ],
  "conversion_in_progress": false
}
```

Если операция с pile выполняется, вывод JSON дополнительно содержит `pending_pile_operation` с полями `pile_name`, `kind` и `error_reason`. Во всех форматах используются одинаковые названия состояний, режимов хранения и фаз синхронизации. CSV использует имена колонок таблицы, а для `piles` также выводит `Generation`. В полном CSV `PileNamePresent` позволяет отличить пайл с пустым именем от неизвестного размещения.

Вывести состояние в формате CSV:

```bash
{{ ydb-cli }} admin cluster bridge list --format csv
```

```csv
Pile,PileState,DatabasesSync,CurrentOperation,LastError,Generation
pile-a,PRIMARY,3/3,,,4
pile-b,SYNCHRONIZED,2/3,,,4
```

Показать подробную сводку синхронизации базы данных `/Root/db1` по pile:

```bash
{{ ydb-cli }} admin cluster bridge list databases --database-path /Root/db1 -A
```

Показать только части групп этой базы данных с незавершённой синхронизацией:

```bash
{{ ydb-cli }} admin cluster bridge list groups --database-path /Root/db1 --not-synced
```

Пустой результат с `--not-synced` означает, что среди выбранных данных нет незавершённой требуемой синхронизации. Для просмотра всех частей, включая уже синхронизированные и не требующие синхронизации, не указывайте этот параметр.
