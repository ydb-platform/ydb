{% if backend_name == "YDB" and oss == true %}

{% if feature_flags.enable_local_bloom_ngram_filter_index == false %}
{% note warning "Экспериментальная функциональность" %}

Функциональность находится в разработке и по умолчанию выключена флагом [`enable_local_bloom_ngram_filter_index`](../../../../reference/configuration/feature_flags.md). Её поведение может измениться без сохранения обратной совместимости, а сама функциональность может так и не стать общедоступной. Включение флага может привести к ошибкам, нестабильной работе кластера или невозможности сменить версию YDB. Не включайте флаг в production-кластерах. [Подробнее](../../../../reference/configuration/feature_flags.md#experimental).

{% endnote %}
{% endif %}

{% endif %}
