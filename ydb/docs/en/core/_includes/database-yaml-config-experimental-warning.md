{% if feature_flags.database_yaml_config_allowed == false %}
{% note warning "Experimental feature" %}

This feature is under development and is disabled by default by the [`database_yaml_config_allowed`](../reference/configuration/feature_flags.md) flag.

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
