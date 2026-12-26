{% if feature_flags.database_yaml_config_allowed == false %}
{% note warning "Экспериментальная функциональность" %}

Функциональность находится в разработке и по умолчанию выключена флагом [`database_yaml_config_allowed`](../reference/configuration/feature_flags.md).

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
