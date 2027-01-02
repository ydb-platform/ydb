{% if feature_flags.enable_cs_default_values == false %}
{% note info "Feature is disabled by default" %}

In this version, `DEFAULT` support for [column-oriented tables](../../../../concepts/datamodel/table.md#column-oriented-tables) is disabled by default by the [`enable_cs_default_values`](../../../../reference/configuration/feature_flags.md) flag. [How to check availability](../../../../reference/configuration/feature_flags.md#check-availability).

{% endnote %}
{% endif %}
