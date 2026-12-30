{% if feature_flags.enable_export_in_parquet == false %}
{% note warning "Экспериментальная функциональность" %}

Функциональность находится в разработке и по умолчанию выключена флагом [`enable_export_in_parquet`](../reference/configuration/feature_flags.md).

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
