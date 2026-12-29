{% if feature_flags.enable_fulltext_index_row_id == false %}
{% note warning "Экспериментальная функциональность" %}

По умолчанию индекс можно создать только на таблице, у которой [первичный ключ](../concepts/glossary.md#primary-key) состоит из одной колонки типа `Uint64`, `Int64`, `Uint32` или `Int32`. Поддержка других первичных ключей, в том числе составных, доступна при включённом флаге [`enable_fulltext_index_row_id`](../reference/configuration/feature_flags.md).

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% else %}
По умолчанию индекс можно создать на таблице с любым [первичным ключом](../concepts/glossary.md#primary-key), в том числе составным.
{% endif %}
