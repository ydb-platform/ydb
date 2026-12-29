{% if feature_flags.enable_add_colums_with_defaults == false %}
{% note warning "Experimental feature" %}

This feature is under development and is disabled by default by the [`enable_add_colums_with_defaults`](../reference/configuration/feature_flags.md) flag.

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
