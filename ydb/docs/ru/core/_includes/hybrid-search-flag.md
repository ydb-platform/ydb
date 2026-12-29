{% if proto_flags.NKikimrConfig.TTableServiceConfig.enable_hybrid_search == false %}
{% note warning "Экспериментальная функциональность" %}

Поддержка гибридного поиска по умолчанию выключена. Запросы с `HybridRank` доступны только при включённом флаге [`table_service_config.enable_hybrid_search`](../reference/configuration/table_service_config.md#enable-hybrid-search).

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% else %}
Флаг [`table_service_config.enable_hybrid_search`](../reference/configuration/table_service_config.md#enable-hybrid-search) управляет гибридным поиском на сервере и по умолчанию включён.
{% endif %}
