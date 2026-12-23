{% if feature_flags.enable_single_composite_action_group == false %}
{% note warning "Экспериментальная функциональность: --require-all для нескольких целей" %}

В Maintenance API выдача разрешений одной группой по умолчанию отключена флагом [`enable_single_composite_action_group`](../reference/configuration/feature_flags.md#check-availability).

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
