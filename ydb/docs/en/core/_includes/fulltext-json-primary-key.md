{% if feature_flags.enable_fulltext_index_row_id == false %}
{% note warning "Experimental feature" %}

By default, you can create the index only if the table's [primary key](../concepts/glossary.md#primary-key) consists of a single `Uint64`, `Int64`, `Uint32`, or `Int32` column. Support for other primary keys, including composite keys, requires the [`enable_fulltext_index_row_id`](../reference/configuration/feature_flags.md) flag to be enabled.

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% else %}
By default, you can create the index on a table with any [primary key](../concepts/glossary.md#primary-key), including a composite key.
{% endif %}
