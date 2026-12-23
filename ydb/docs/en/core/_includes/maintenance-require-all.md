{% if feature_flags.enable_single_composite_action_group == false %}
{% note warning "Multiple targets with --require-all" %}

Requesting multiple permissions as a group (`--require-all`) requires the [`enable_single_composite_action_group`](../reference/configuration/feature_flags.md#check-availability) flag. It is off by default.

{% endnote %}
{% endif %}
