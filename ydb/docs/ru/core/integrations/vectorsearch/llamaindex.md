# LlamaIndex

[LlamaIndex](https://developers.llamaindex.ai/python/framework/) позволяет создавать на Python приложения, которые ищут информацию в ваших данных и передают её языковой модели. Интеграция `llama-index-ydb` использует {{ ydb-short-name }} как векторное хранилище для приложений с [RAG](https://developers.llamaindex.ai/python/framework/understanding/rag/). Фрагменты документов и их эмбеддинги хранятся в {{ ydb-short-name }}.

## Установка {#setup}

Используйте Python 3.10 или новее. Установите пакет интеграции.

```shell
pip install llama-index-ydb
```

## Настройка векторного хранилища {#configuration}

Создайте `YDBVectorStore` из модуля `llama_index.vector_stores.ydb` и передайте его в [`VectorStoreIndex`](https://developers.llamaindex.ai/python/framework/module_guides/indexing/vector_store_index/) LlamaIndex. При создании индекса укажите модель эмбеддингов. Если вы открываете заполненное хранилище через `VectorStoreIndex.from_vector_store()`, используйте ту же модель, которой были рассчитаны сохранённые эмбеддинги.

| Параметр `YDBVectorStore` | По умолчанию | Описание |
| --- | --- | --- |
| `host`, `port`, `database` | `localhost`, `2136`, `/local` | Хост, порт gRPC и путь к базе данных. |
| `secure` | `False` | Значение `True` включает подключение по TLS (`grpcs`). |
| `credentials` | `None` | По умолчанию используется анонимный доступ. Для аутентификации передайте объект `ydb.Credentials` или словарь с `token`, парой `username` и `password` либо `service_account_json`. |
| `table_name` | `llamaindex_nodes` | Таблица для фрагментов документов, метаданных и эмбеддингов. Имя начинается с буквы или подчёркивания и содержит только латинские буквы, цифры и подчёркивания. |
| `embed_dim` | `1536` | Размерность эмбеддингов документов и запросов. Должна совпадать с размерностью выходного вектора модели. |
| `perform_setup` | `True` | Создать таблицу при инициализации, если её ещё нет. При `False` используйте существующую таблицу со схемой хранилища. |
| `batch_size` | `100` | Максимальное число фрагментов документов в одном пакете записи. |

### Требования к режимам с индексами {#index-prerequisites}

Хранилище использует первичный ключ `Utf8`. Для полнотекстового поиска и индексов метаданных включите на сервере флаг `enable_fulltext_index_row_id`. Для индексов метаданных также включите `enable_json_index` и `enable_json_index_auto_select`. Обычный векторный поиск без индекса не требует этих флагов.

{% include [llamaindex-enable-fulltext-index-row-id-experimental-warning](../../_includes/llamaindex-enable-fulltext-index-row-id-experimental-warning.md) %}

{% include [llamaindex-enable-json-index-experimental-warning](../../_includes/llamaindex-enable-json-index-experimental-warning.md) %}

{% include [llamaindex-enable-json-index-auto-select-experimental-warning](../../_includes/llamaindex-enable-json-index-auto-select-experimental-warning.md) %}

В этой версии для гибридного поиска также включите на сервере `table_service_config.enable_hybrid_search`.

## Поиск {#search}

В следующих фрагментах кода `index` обозначает инициализированный `VectorStoreIndex`. Режим поиска задаётся параметром `vector_store_query_mode` метода `index.as_retriever()`. Чтобы получить найденные фрагменты, передайте текст запроса в метод `retrieve()`.

### Векторный поиск {#vector-search}

В режиме `default` интеграция вычисляет эмбеддинг запроса и сравнивает его с сохранёнными эмбеддингами. Так можно найти фрагменты, близкие по смыслу. Параметр `similarity_top_k` ограничивает число результатов. Значение по умолчанию `2`.

```python
retriever = index.as_retriever(vector_store_query_mode="default", similarity_top_k=5)
results = retriever.retrieve("What search modes does YDB support?")
```

| Параметр `YDBVectorStore` | По умолчанию | Описание |
| --- | --- | --- |
| `strategy` | `CosineSimilarity` | Векторная метрика. Также доступны `InnerProductSimilarity`, `CosineDistance`, `EuclideanDistance` и `ManhattanDistance`. При использовании существующего индекса укажите метрику, с которой он был построен. |
| `index_enabled` | `False` | Значение `True` включает [векторный индекс](../../dev/vector-indexes.md) для запросов без фильтров. Если параметр выключен или в запросе есть фильтр, интеграция вычисляет точную оценку для каждой подходящей строки. |
| `index_name` | `llamaindex_vector_index` | Имя создаваемого или существующего векторного индекса. |
| `index_config_levels` | `2` | Число уровней дерева векторного индекса. |
| `index_config_clusters` | `128` | Число кластеров k-means на первом уровне и внутри каждого родительского кластера на следующих уровнях. |
| `index_tree_search_top_size` | `None` | Число ближайших кластеров, просматриваемых на каждом уровне. При `None` действует значение по умолчанию на сервере. Увеличение значения может повысить полноту поиска и увеличивает объём читаемых данных. |

Первый запрос, которому нужен векторный индекс, создаёт его при отсутствии и ждёт готовности. Параметры построения применяются к новым индексам.

### Полнотекстовый поиск BM25 {#fulltext-search}

Установите `fulltext_index_enabled=True` в `YDBVectorStore` и выберите режим `text_search` (также доступен как `sparse`). Интеграция ищет термины из текста запроса и ранжирует фрагменты по BM25. Число результатов ограничивает параметр `sparse_top_k`. По умолчанию он равен `similarity_top_k`.

```python
retriever = index.as_retriever(vector_store_query_mode="text_search", similarity_top_k=5)
results = retriever.retrieve("vector search")
```

По умолчанию `fulltext_index_enabled` равен `False`. Имя [полнотекстового индекса с ранжированием](../../dev/fulltext-indexes.md) задаёт параметр `fulltext_index_name`. Его значение по умолчанию `llamaindex_fulltext_index`. При первом полнотекстовом запросе интеграция создаёт индекс на текстовой колонке, если его ещё нет, и ждёт готовности.

### Гибридный поиск {#hybrid-search}

Установите `index_enabled=True`, `fulltext_index_enabled=True` и `hybrid_search_enabled=True` в `YDBVectorStore`. По умолчанию последний параметр равен `False`. В режиме `hybrid` поиск по тексту и эмбеддингам выполняется в одном запросе. {{ ydb-short-name }} объединяет ранжирование с помощью [`HybridRank`](../../yql/reference/syntax/select/hybrid_search.md).

```python
retriever = index.as_retriever(
    vector_store_query_mode="hybrid",
    similarity_top_k=20,
    sparse_top_k=20,
    hybrid_top_k=5,
    alpha=0.5,
)
results = retriever.retrieve("What search modes does YDB support?")
```

| Параметр поиска | Описание |
| --- | --- |
| `similarity_top_k` | Число кандидатов из векторного поиска. |
| `sparse_top_k` | Число кандидатов из полнотекстового поиска. По умолчанию равен `similarity_top_k`. |
| `hybrid_top_k` | Максимальное число результатов после объединения. По умолчанию равен `similarity_top_k`. |
| `alpha` | Вес векторного ранжирования от `0` до `1`. Вес полнотекстового ранжирования равен `1 - alpha`. Значение по умолчанию `0.5`. |

При первом гибридном запросе интеграция создаёт недостающие индексы и ждёт готовности. {{ ydb-short-name }} возвращает фрагменты в порядке объединённого ранжирования. Числовая оценка для объединённого результата не возвращается.

### Фильтры по метаданным {#metadata-filters}

Передайте объект LlamaIndex `MetadataFilters` параметром `filters` метода `index.as_retriever()`. Фильтры доступны во всех режимах поиска. Например, чтобы искать только среди фрагментов с `source="guide"` в метаданных, используйте фильтр на равенство.

```python
from llama_index.core.vector_stores.types import MetadataFilter, MetadataFilters

filters = MetadataFilters(filters=[MetadataFilter(key="source", value="guide")])
results = index.as_retriever(filters=filters, similarity_top_k=5).retrieve("vector search")
```

Фильтры работают по ключам метаданных верхнего уровня. Можно сравнивать значения, проверять вхождение в список или массив, искать подстроки и проверять, отсутствует ли значение, равно ли оно null или пустому массиву. Условия объединяются операторами `AND`, `OR` и унарным `NOT`.

Чтобы ограничить поиск идентификаторами документов, передайте `doc_ids` в `index.as_retriever()`. Для поиска по идентификаторам фрагментов создайте `VectorIndexRetriever` напрямую и передайте их в `node_ids`. В этом примере используется идентификатор первого фрагмента, найденного предыдущим запросом.

```python
from llama_index.core.indices.vector_store.retrievers import VectorIndexRetriever

fragment_id = results[0].node.node_id
retriever = VectorIndexRetriever(index=index, node_ids=[fragment_id], similarity_top_k=5)
results = retriever.retrieve("vector search")
```

| Параметр `YDBVectorStore` | По умолчанию | Описание |
| --- | --- | --- |
| `indexed_metadata_keys` | `None` | Пары ключей метаданных и типов значений фильтра (`Utf8`, `Int64` или `Double`), например `{"source": "Utf8"}`. Позволяет использовать индекс для подходящих условий по этим ключам. |
| `metadata_index_name` | `llamaindex_metadata_index` | Имя общего [JSON-индекса](../../dev/json-indexes.md) на колонке метаданных. Первый фильтр по настроенному ключу создаёт или использует этот индекс. |

Гибридный поиск применяет фильтры по метаданным и идентификаторам после объединения кандидатов. Поэтому результатов может быть меньше, чем `hybrid_top_k`. Для избирательных фильтров увеличьте число кандидатов из обоих видов поиска.

## Пример на локальной {{ ydb-short-name }} {#usage}

[Запустите {{ ydb-short-name }} в Docker](../../quickstart.md#install). Установите пакет для модели эмбеддингов, которая используется в примере.

```shell
pip install llama-index-embeddings-huggingface
```

[Модель эмбеддингов](https://huggingface.co/BAAI/bge-small-en-v1.5) загружается при первом запуске и выдаёт векторы размерности 384. Пример записывает фрагменты документов и их эмбеддинги в таблицу `llamaindex_example` через `VectorStoreIndex.from_documents()`, затем выполняет векторный поиск.

```python
from llama_index.core import Document, StorageContext, VectorStoreIndex
from llama_index.embeddings.huggingface import HuggingFaceEmbedding
from llama_index.vector_stores.ydb import YDBVectorStore

model = HuggingFaceEmbedding(model_name="BAAI/bge-small-en-v1.5")
store = YDBVectorStore(
    host="localhost",
    port=2136,
    database="/local",
    table_name="llamaindex_example",
    embed_dim=384,
)

index = VectorStoreIndex.from_documents(
    [
        Document(text="YDB supports vector, full-text, and hybrid search."),
        Document(text="Transactions group operations into a single unit of work."),
    ],
    storage_context=StorageContext.from_defaults(vector_store=store),
    embed_model=model,
)

retriever = index.as_retriever(similarity_top_k=1)
for hit in retriever.retrieve("What search modes does YDB support?"):
    print(hit.node.get_content())

store.close()
```

Пример выводит найденный фрагмент.

```text
YDB supports vector, full-text, and hybrid search.
```

## См. также {#see-also}

- [Исходный код и настройки интеграции](https://github.com/ydb-platform/llama-index-ydb)
- [Ноутбук Jupyter с векторным поиском, фильтрами и гибридным поиском](https://github.com/ydb-platform/llama-index-ydb/blob/main/examples/basic_example.ipynb)
