{% if feature_flags.enable_fulltext_index_row_id == false %}
{% note warning "Experimental feature" %}

This feature is under development and is disabled by default by the [`enable_fulltext_index_row_id`](../reference/configuration/feature_flags.md) flag.

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
