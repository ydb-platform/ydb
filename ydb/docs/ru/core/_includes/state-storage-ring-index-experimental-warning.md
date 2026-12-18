{% if feature_flags.enable_state_storage_self_heal_ring_index_selection == false %}
{% note warning "Экспериментальная функциональность" %}

Функциональность находится в разработке и по умолчанию выключена флагом [`enable_state_storage_self_heal_ring_index_selection`](../reference/configuration/feature_flags.md).

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
