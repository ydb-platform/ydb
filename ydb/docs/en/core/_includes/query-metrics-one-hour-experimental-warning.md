{% if feature_flags.collect_hour_metric == false %}
{% note warning "Experimental feature" %}

This feature is under development and is disabled by default by the [`collect_hour_metric`](../reference/configuration/feature_flags.md) flag.

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
