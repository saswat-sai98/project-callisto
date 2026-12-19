{% macro qualify_on_grain(pk_list, order_col = 'updated_at') %}
    
    {% set sql %}
        qualify row_number() over (partition by 
        {% for i in pk_list %}
            {{ i }}
            {% if not loop.last %} , {% endif %}
        {% endfor %}
        order by {{ order_col }} desc 
        ) = 1
    {% endset %}
    {% do return(sql) %}
    
{% endmacro %}