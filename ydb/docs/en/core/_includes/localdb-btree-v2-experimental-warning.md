{% if feature_flags.enable_local_db_btree_index_v2 == false %}
{% note warning "Experimental feature" %}

This feature is under development and is disabled by default by the [`enable_local_dbbtree_index_v2`](../reference/configuration/feature_flags.md) flag.

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
