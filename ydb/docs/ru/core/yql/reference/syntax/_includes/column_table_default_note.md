{% if feature_flags.enable_cs_default_values == false %}
{% note info "Функциональность выключена по умолчанию" %}

В этой версии поддержка `DEFAULT` для [колоночных таблиц](../../../../concepts/datamodel/table.md#column-oriented-tables) по умолчанию выключена флагом [`enable_cs_default_values`](../../../../reference/configuration/feature_flags.md). [Как проверить доступность](../../../../reference/configuration/feature_flags.md#check-availability).

{% endnote %}
{% endif %}
