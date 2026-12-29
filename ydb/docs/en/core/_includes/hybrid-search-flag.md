{% if proto_flags.NKikimrConfig.TTableServiceConfig.enable_hybrid_search == false %}
{% note warning "Experimental feature" %}

Hybrid search is disabled by default. Queries that use `HybridRank` work only when the [`table_service_config.enable_hybrid_search`](../reference/configuration/table_service_config.md#enable-hybrid-search) flag is enabled.

{% include [experimental-feature-warning-body](experimental-feature-warning-body.md) %}

{% endnote %}
{% else %}
The [`table_service_config.enable_hybrid_search`](../reference/configuration/table_service_config.md#enable-hybrid-search) flag controls hybrid search on the server and is enabled by default.
{% endif %}
