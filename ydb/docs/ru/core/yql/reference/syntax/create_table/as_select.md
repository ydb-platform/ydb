# Создание и заполнение таблицы на основе результатов запроса

{% include [enable_local_min_max_index_warning.md](../_includes/enable_local_min_max_index_warning.md) %}

{% include [enable_local_bloom_filter_index_warning.md](../_includes/enable_local_bloom_filter_index_warning.md) %}

{% include [enable_local_bloom_ngram_filter_index_warning.md](../_includes/enable_local_bloom_ngram_filter_index_warning.md) %}

{% include [not_allow_for_oltp](../../../../_includes/not_allow_for_oltp_note.md) %}

Вызов `CREATE TABLE AS` создает новую {% if concept_table %}[таблицу]({{ concept_table }}){% else %}таблицу{% endif %}, которая заполнена данными из результатов запроса.

```yql
CREATE TABLE <table_name> (
  PRIMARY KEY ( <column>[, ...])
  [, INDEX <index_name> LOCAL USING <index_type>
      ON ( <index_columns> )
      [WITH ( <parameter_name> = <parameter_value>[, ...])]
    [, ...]]
)
[PARTITION BY HASH ( <column>[, ...])]
WITH (STORE = COLUMN[, <setting_name> = <setting_value>[, ...]])
AS SELECT ...
```

Имена и типы колонок будут соответствовать результатам `SELECT`.
Для колонок [неопционального типа](../../types/optional.md) также будет выставлен модификатор `NOT NULL`.

В этой форме нельзя явно объявлять колонки (с типами или без них) и [группы колонок](family.md). Первичный ключ, ключи партиционирования и индексы ссылаются на имена колонок результата `SELECT`. Поддерживаются [дополнительные параметры таблицы](with.md).

В колоночной таблице не поддерживаются [вторичные индексы](secondary_index.md), [векторные индексы](vector_index.md) и [полнотекстовые индексы](fulltext_index.md).

В качестве `<index_type>` можно указать [`bloom_filter` или `bloom_ngram_filter`](bloom_skip_index.md), а также [`min_max`](min_max_index.md).


## Особенности

{% note warning %}

Запись строк производится с полной перезаписью строки, как при использовании [`REPLACE INTO`](../replace_into.md), но при этом отсутствуют гарантии на порядок записи строк в таблицу.

Если `SELECT` вернул 2 или более строки с одним и тем же значением первичного ключа, то после завершения выполнения `CREATE TABLE AS` в созданной таблице будет только одна запись с таким значением первичного ключа. При этом какая именно из записей найденных в `SELECT` будет добавлена - в общем случае не определено.

{% endnote %}


* `CREATE TABLE AS` поддерживается только в режиме [неявного контроля транзакций](../../../../concepts/transactions.md#implicit). Таблица появится по указанному пути уже заполненной.

* `CREATE TABLE AS` может быть только единственным [DML](https://en.wikipedia.org/wiki/Data_manipulation_language)/[DDL](https://en.wikipedia.org/wiki/Data_definition_language) выражением в запросе. Допустимо использование [PRAGMA](../pragma.md), [DECLARE](../declare.md) и [именованных выражений](../expressions.md#named-nodes).

* `CREATE TABLE AS` не конфликтует с другими транзакциями. При выполнении запроса не используются блокировки, а все чтения производятся из консистентного снапшота. Балансировка или разделение [таблеток](../../../../concepts/glossary.md#tablet) не приводят к ошибкам.

* `CREATE TABLE AS` позволяет использовать в одном запросе и [колоночные таблицы](../../../../concepts/glossary.md#column-oriented-table), и [строковые таблицы](../../../../concepts/glossary.md#row-oriented-table).

* `CREATE TABLE AS` создаёт таблицу во временной директории `.tmp/sessions`, а после успешной записи данных перемещает её в указанное место. Если операция прервётся из-за ошибки, временная таблица не удаляется мгновенно, а остаётся в системе ещё на некоторое время.

## Примеры

* Создание колоночной таблицы из результатов запроса

```yql
CREATE TABLE my_table (
    PRIMARY KEY (key1, key2)
) WITH (
    STORE=COLUMN
) AS SELECT 
    key AS key1,
    Unwrap(other_key) AS key2,
    value,
    String::Contains(value, "test") AS has_test
FROM other_table;
```
