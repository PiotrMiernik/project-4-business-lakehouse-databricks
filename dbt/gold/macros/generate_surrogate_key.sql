{% macro generate_surrogate_key(columns) %}

    SHA2(
        TO_JSON(
            ARRAY(
                {% for column in columns %}
                    CAST({{ column }} AS STRING)
                    {% if not loop.last %}, {% endif %}
                {% endfor %}
            )
        ),
        256
    )

{% endmacro %}