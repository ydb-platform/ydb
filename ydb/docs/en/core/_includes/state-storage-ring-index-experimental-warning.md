{% if feature_flags.enable_state_storage_self_heal_ring_index_selection == false %}
{% note warning "Experimental feature" %}

This feature is under development and is disabled by default by the [`enable_state_storage_self_heal_ring_index_selection`](../reference/configuration/feature_flags.md) flag.

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
