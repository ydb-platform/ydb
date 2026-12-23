{% if feature_flags.enable_kill_session == false %}
{% note info "Feature is disabled by default" %}

In this version, the `KILL SESSION` statement is disabled by the [`enable_kill_session`](../reference/configuration/feature_flags.md) flag. It becomes available after the flag is enabled in the cluster configuration.

{% endnote %}
{% endif %}
