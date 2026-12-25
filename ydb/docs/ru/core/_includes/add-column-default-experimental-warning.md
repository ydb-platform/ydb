{% if feature_flags.enable_add_colums_with_defaults == false %}
{% note warning "Экспериментальная функциональность" %}

Функциональность находится в разработке и по умолчанию выключена флагом [`enable_add_colums_with_defaults`](../reference/configuration/index.md#feature_flags).

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
