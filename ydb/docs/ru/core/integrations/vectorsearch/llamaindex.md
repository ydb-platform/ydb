# LlamaIndex

[LlamaIndex](https://developers.llamaindex.ai/python/framework/) позволяет создавать на Python приложения, которые ищут информацию в ваших данных и передают её языковой модели. Интеграция `llama-index-ydb` использует {{ ydb-short-name }} как векторное хранилище для приложений с [RAG](https://developers.llamaindex.ai/python/framework/understanding/rag/). Фрагменты документов и их эмбеддинги хранятся в {{ ydb-short-name }}.

## Установка {#setup}

Используйте Python 3.10 или новее. [Установите и запустите {{ ydb-short-name }} в Docker](../../quickstart.md#install), затем установите интеграцию и пакет для локальной модели эмбеддингов.

```shell
pip install llama-index-ydb llama-index-embeddings-huggingface
```

## Загрузка документов и поиск {#usage}

Пример подключается к локальной базе данных по адресу `localhost:2136` и использует таблицу `llamaindex_example`. [Модель эмбеддингов](https://huggingface.co/BAAI/bge-small-en-v1.5) загружается при первом запуске и выдаёт векторы размерности 384. Это значение передаётся в параметре `embed_dim`.

Метод [`VectorStoreIndex.from_documents()`](https://developers.llamaindex.ai/python/framework/module_guides/indexing/vector_store_index/) разбивает документы на фрагменты, вычисляет эмбеддинги и записывает их в {{ ydb-short-name }} через `YDBVectorStore`. Поисковый запрос возвращает фрагмент, эмбеддинг которого ближе всего к эмбеддингу запроса.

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

## Режимы поиска и фильтры {#search}

Режим поиска задаётся параметром `vector_store_query_mode` метода `index.as_retriever()`.

| Режим | Когда использовать | Настройки хранилища |
| --- | --- | --- |
| `default` | Найти фрагменты, близкие по смыслу, даже если в них использованы другие слова. | Для точного поиска дополнительные настройки не нужны. |
| `text_search` | Найти фрагменты с поисковыми терминами. {{ ydb-short-name }} ранжирует их по BM25. | `fulltext_index_enabled=True` |
| `hybrid` | Объединить результаты векторного поиска и BM25 с помощью `HybridRank`. | `index_enabled=True`, `fulltext_index_enabled=True` и `hybrid_search_enabled=True` |

Для полнотекстового поиска сервер должен поддерживать [полнотекстовые индексы](../../dev/fulltext-indexes.md) на таблицах с первичным ключом типа `Utf8`. Для гибридного поиска также нужна поддержка [`HybridRank`](../../dev/hybrid-search.md). Флаги для их включения приведены в [настройках сервера для интеграции](https://github.com/ydb-platform/llama-index-ydb#ydb-server-configuration).

Чтобы ограничить результаты по языку, источнику или другим атрибутам, передайте объект LlamaIndex `MetadataFilters` параметром `filters` метода `index.as_retriever()`. В гибридном режиме фильтр применяется после объединения кандидатов, поэтому результатов может быть меньше, чем запрошено.

## См. также {#see-also}

- [Исходный код и настройки интеграции](https://github.com/ydb-platform/llama-index-ydb)
- [Ноутбук Jupyter с векторным поиском, фильтрами и гибридным поиском](https://github.com/ydb-platform/llama-index-ydb/blob/main/examples/basic_example.ipynb)
