# LlamaIndex

[LlamaIndex](https://developers.llamaindex.ai/python/framework/) is a Python framework for building applications that retrieve information from your data and pass it to a language model. The `llama-index-ydb` integration uses {{ ydb-short-name }} as a vector store for [RAG](https://developers.llamaindex.ai/python/framework/understanding/rag/) applications. It stores document fragments and their embeddings in {{ ydb-short-name }}.

## Installation {#setup}

Use Python 3.10 or later. [Install and start {{ ydb-short-name }} in Docker](../../quickstart.md#install) and install the integration and the package for the local embedding model.

```shell
pip install llama-index-ydb llama-index-embeddings-huggingface
```

## Add documents and search {#usage}

The example connects to the local database at `localhost:2136` and uses the `llamaindex_example` table. [The embedding model](https://huggingface.co/BAAI/bge-small-en-v1.5) downloads on the first run and produces 384-dimensional vectors, which determines the value of `embed_dim`.

[`VectorStoreIndex.from_documents()`](https://developers.llamaindex.ai/python/framework/module_guides/indexing/vector_store_index/) splits the documents into fragments, generates embeddings, and writes them to {{ ydb-short-name }} through `YDBVectorStore`. The retriever returns the fragment whose embedding is most similar to the query embedding.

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

The example prints the retrieved fragment.

```text
YDB supports vector, full-text, and hybrid search.
```

## Search modes and filters {#search}

Select the search mode with the `vector_store_query_mode` argument to `index.as_retriever()`.

| Mode | When to use it | Store settings |
| --- | --- | --- |
| `default` | Find fragments with a similar meaning, even when they use different words. | No additional settings for an exact scan. |
| `text_search` | Find fragments that contain search terms. {{ ydb-short-name }} ranks them using BM25. | `fulltext_index_enabled=True` |
| `hybrid` | Combine vector and BM25 rankings using `HybridRank`. | `index_enabled=True`, `fulltext_index_enabled=True`, and `hybrid_search_enabled=True` |

For text search, the server must support [full-text indexes](../../dev/fulltext-indexes.md) on a table with a `Utf8` primary key. Hybrid search also requires [`HybridRank`](../../dev/hybrid-search.md). See the [server configuration for the integration](https://github.com/ydb-platform/llama-index-ydb#ydb-server-configuration) for the applicable feature flags.

To restrict results by attributes such as language or source, pass LlamaIndex `MetadataFilters` as `filters` to `index.as_retriever()`. Hybrid search applies the filter after combining candidates, so it can return fewer results than requested.

## See also {#see-also}

- [Integration source code and configuration](https://github.com/ydb-platform/llama-index-ydb)
- [Jupyter notebook with vector search, metadata filters, and hybrid search](https://github.com/ydb-platform/llama-index-ydb/blob/main/examples/basic_example.ipynb)
