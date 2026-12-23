{% if feature_flags.enable_single_composite_action_group == false %}
{% note warning "Несколько целей с --require-all" %}

Чтобы запросить несколько разрешений одной группой (`--require-all`), нужен флаг [`enable_single_composite_action_group`](../reference/configuration/feature_flags.md#check-availability). По умолчанию он выключен.

{% endnote %}
{% endif %}
