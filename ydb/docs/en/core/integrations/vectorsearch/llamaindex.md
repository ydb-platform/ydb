# LlamaIndex

[LlamaIndex](https://developers.llamaindex.ai/python/framework/) is a Python framework for building applications that retrieve information from your data and pass it to a language model. The `llama-index-ydb` integration uses {{ ydb-short-name }} as a vector store for [RAG](https://developers.llamaindex.ai/python/framework/understanding/rag/) applications. It stores document fragments and their embeddings in {{ ydb-short-name }}.

## Installation {#setup}

Use Python 3.10 or later. Install the integration into your Python environment.

```shell
pip install llama-index-ydb
```

## Configure the vector store {#configuration}

Create a `YDBVectorStore` from `llama_index.vector_stores.ydb` and pass it to the LlamaIndex [`VectorStoreIndex`](https://developers.llamaindex.ai/python/framework/module_guides/indexing/vector_store_index/). Supply an embedding model when creating the index. When opening a populated store with `VectorStoreIndex.from_vector_store()`, use the same model that produced the stored embeddings.

| `YDBVectorStore` parameter | Default | Description |
| --- | --- | --- |
| `host`, `port`, `database` | `localhost`, `2136`, `/local` | Database host, gRPC port, and database path. |
| `secure` | `False` | Set to `True` to connect over TLS (`grpcs`). |
| `credentials` | `None` | Anonymous access by default. To authenticate, pass a `ydb.Credentials` object or a dictionary with `token`, `username` and `password`, or `service_account_json`. |
| `table_name` | `llamaindex_nodes` | Table for document fragments, metadata, and embeddings. Start the name with a letter or underscore and use only Latin letters, digits, and underscores. |
| `embed_dim` | `1536` | Dimension of the embeddings used for both documents and queries. Match this value to the model output. |
| `perform_setup` | `True` | Create the table on initialization if it is missing. With `False`, use an existing table with the store schema. |
| `batch_size` | `100` | Maximum number of document fragments in one write batch. |

### Requirements for index-backed modes {#index-prerequisites}

The store uses an `Utf8` primary key. For full-text search and indexed metadata filters, enable the server flag `enable_fulltext_index_row_id`. Indexed metadata filters also require `enable_json_index` and `enable_json_index_auto_select`. Ordinary vector search without an index does not require these flags.

{% include [llamaindex-enable-fulltext-index-row-id-experimental-warning](../../_includes/llamaindex-enable-fulltext-index-row-id-experimental-warning.md) %}

{% include [llamaindex-enable-json-index-experimental-warning](../../_includes/llamaindex-enable-json-index-experimental-warning.md) %}

{% include [llamaindex-enable-json-index-auto-select-experimental-warning](../../_includes/llamaindex-enable-json-index-auto-select-experimental-warning.md) %}

In this release, also enable `table_service_config.enable_hybrid_search` on the server for hybrid search.

## Search {#search}

The following snippets use an initialized `VectorStoreIndex` named `index`. Select a search mode with `vector_store_query_mode` in `index.as_retriever()`. Call `retrieve()` with the query text to get the matching fragments.

### Vector search {#vector-search}

Use `default` mode to find fragments by semantic similarity. The integration embeds the query text and compares it with stored embeddings. `similarity_top_k` is the maximum number of results and defaults to `2`.

```python
retriever = index.as_retriever(vector_store_query_mode="default", similarity_top_k=5)
results = retriever.retrieve("What search modes does YDB support?")
```

| `YDBVectorStore` parameter | Default | Description |
| --- | --- | --- |
| `strategy` | `CosineSimilarity` | Vector metric. Other values are `InnerProductSimilarity`, `CosineDistance`, `EuclideanDistance`, and `ManhattanDistance`. Use the same metric as the existing vector index when reusing one. |
| `index_enabled` | `False` | Set to `True` to use a [vector index](../../dev/vector-indexes.md) for unfiltered queries. The integration scores rows exactly when this setting is off or when the query has a filter. |
| `index_name` | `llamaindex_vector_index` | Name of the vector index to create or reuse. |
| `index_config_levels` | `2` | Number of levels in the vector index tree. |
| `index_config_clusters` | `128` | Number of k-means clusters at the first level and within each parent cluster at deeper levels. |
| `index_tree_search_top_size` | `None` | Number of nearest clusters to search at each level. With `None`, the server default applies. A higher value can improve recall and increases the amount of data read. |

The first query that needs a vector index creates it if it is missing and waits until it is ready. Index build settings apply to new indexes.

### Full-text search with BM25 {#fulltext-search}

Set `fulltext_index_enabled=True` in `YDBVectorStore` and use `text_search` mode (also available as `sparse`). The integration uses the query text to find matching terms and ranks fragments by BM25. Set `sparse_top_k` to limit the number of results. Its default is the value of `similarity_top_k`.

```python
retriever = index.as_retriever(vector_store_query_mode="text_search", similarity_top_k=5)
results = retriever.retrieve("vector search")
```

`fulltext_index_enabled` defaults to `False`. Use `fulltext_index_name` to customize the name of the [full-text relevance index](../../dev/fulltext-indexes.md). The default is `llamaindex_fulltext_index`. The first full-text query creates the index on the text column if it is missing and waits until it is ready.

### Hybrid search {#hybrid-search}

Set `index_enabled=True`, `fulltext_index_enabled=True`, and `hybrid_search_enabled=True` in `YDBVectorStore`. The last setting defaults to `False`. Use `hybrid` mode to search by text and embedding in the same query. {{ ydb-short-name }} combines their rankings with [`HybridRank`](../../yql/reference/syntax/select/hybrid_search.md).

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

| Retriever parameter | Description |
| --- | --- |
| `similarity_top_k` | Number of candidates from the vector branch. |
| `sparse_top_k` | Number of candidates from the BM25 branch. Defaults to `similarity_top_k`. |
| `hybrid_top_k` | Maximum number of results after combining the two rankings. Defaults to `similarity_top_k`. |
| `alpha` | Weight of the vector ranking, from `0` to `1`. The BM25 weight is `1 - alpha`. The default is `0.5`. |

On the first hybrid query, the integration creates any missing indexes and waits until they are ready. {{ ydb-short-name }} returns fragments in combined rank order. The integration returns no numeric combined score.

### Metadata filters {#metadata-filters}

Pass LlamaIndex `MetadataFilters` as `filters` to `index.as_retriever()` in any search mode. For example, to search only fragments whose metadata contains `source="guide"`, use an equality filter.

```python
from llama_index.core.vector_stores.types import MetadataFilter, MetadataFilters

filters = MetadataFilters(filters=[MetadataFilter(key="source", value="guide")])
results = index.as_retriever(filters=filters, similarity_top_k=5).retrieve("vector search")
```

Filters work on top-level metadata keys. You can compare values, test membership in a list or array, match a substring, or test whether a value is missing, null, or an empty array. Combine conditions with `AND`, `OR`, or unary `NOT`.

To restrict search by document ID, pass `doc_ids` to `index.as_retriever()`. To restrict search by fragment ID, create a `VectorIndexRetriever` directly and pass the fragment IDs as `node_ids`. This example uses the ID of the first match from the preceding search.

```python
from llama_index.core.indices.vector_store.retrievers import VectorIndexRetriever

fragment_id = results[0].node.node_id
retriever = VectorIndexRetriever(index=index, node_ids=[fragment_id], similarity_top_k=5)
results = retriever.retrieve("vector search")
```

| `YDBVectorStore` parameter | Default | Description |
| --- | --- | --- |
| `indexed_metadata_keys` | `None` | Pairs of metadata keys and filter value types (`Utf8`, `Int64`, or `Double`), for example `{"source": "Utf8"}`. Use this setting to allow an index to accelerate eligible predicates on these keys. |
| `metadata_index_name` | `llamaindex_metadata_index` | Name of the shared [JSON index](../../dev/json-indexes.md) on the metadata column. The first filter on a configured key creates or reuses this index. |

Hybrid search applies metadata and ID filters after combining candidates. It may return fewer than `hybrid_top_k` results. For selective filters, increase the two branch candidate counts.

## Example on local {{ ydb-short-name }} {#usage}

[Start {{ ydb-short-name }} in Docker](../../quickstart.md#install). Install the embedding package used by this example.

```shell
pip install llama-index-embeddings-huggingface
```

[The embedding model](https://huggingface.co/BAAI/bge-small-en-v1.5) downloads on the first run and produces 384-dimensional vectors. The example uses `VectorStoreIndex.from_documents()` to write the fragments and their embeddings to the `llamaindex_example` table, then runs a vector search.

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

## See also {#see-also}

- [Integration source code and configuration](https://github.com/ydb-platform/llama-index-ydb)
- [Jupyter notebook with vector search, metadata filters, and hybrid search](https://github.com/ydb-platform/llama-index-ydb/blob/main/examples/basic_example.ipynb)
