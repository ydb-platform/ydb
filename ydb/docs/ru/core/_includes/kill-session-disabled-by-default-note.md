{% if feature_flags.enable_kill_session == false %}
{% note info "Функциональность выключена по умолчанию" %}

В этой версии команда `KILL SESSION` выключена флагом [`enable_kill_session`](../reference/configuration/feature_flags.md). Она становится доступна после включения флага в конфигурации кластера.

{% endnote %}
{% endif %}
