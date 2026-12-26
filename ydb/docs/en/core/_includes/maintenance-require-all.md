{% if feature_flags.enable_single_composite_action_group == false %}
{% note warning "Experimental feature: --require-all with multiple targets" %}

Requesting permissions as a group in the Maintenance API requires the [`enable_single_composite_action_group`](../reference/configuration/feature_flags.md#check-availability) flag. This feature is off by default.

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
