{% if feature_flags.enable_json_index_auto_select == false %}
{% note warning "Experimental feature" %}

This feature is under development and is disabled by default by the [`enable_json_index_auto_select`](../reference/configuration/feature_flags.md) flag.

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
