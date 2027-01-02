{% if proto_flags.NKikimrConfig.TTableServiceConfig.enable_hybrid_search == false %}
{% note warning "Экспериментальная функциональность" %}

Поддержка гибридного поиска по умолчанию выключена. Запросы с `HybridRank` доступны только при включённом флаге [`table_service_config.enable_hybrid_search`](../reference/configuration/table_service_config.md).

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% endif %}
