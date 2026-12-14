{% for section in sections.values() -%}
{% for category in definitions if category in section -%}
{{ "\n" -}}
### {{ definitions[category].name }}

{% for text in section[category] -%}
* {{ text }}
{% endfor -%}
{% endfor -%}
{% endfor -%}
{{ "\n" -}}
