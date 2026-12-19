{% macro audit_job_run_start(model_ref) %}
    {% if execute %}
        {% set target_table = model_ref.schema ~ '.' ~ model_ref.identifier %}
        {% set load_type = 'FULL_REFRESH' if flags.FULL_REFRESH else 'INCREMENTAL' %}

        INSERT INTO logs.audit_model_run (
            model,
            layer,
            load_type,
            row_count,
            status,
            invocation_id,
            dbt_node_id,
            materialization,
            ingested_at
        )
        VALUES (
            '{{ model_ref.identifier }}',
            '{{ model_ref.schema | upper }}',
            '{{ load_type }}',
            NULL,
            'RUNNING',
            '{{ invocation_id }}',
            '{{ model.unique_id }}',
            '{{ model.config.materialized }}',
            CURRENT_TIMESTAMP
        )
    {% endif %}
{% endmacro %}

{% macro audit_job_run_end(model_ref) %}
    {% if execute %}
        {% set target_table = model_ref.schema ~ '.' ~ model_ref.identifier %}

        update logs.audit_model_run
        set
            row_count = (select count(*) from {{ model_ref }} where _invocation_id = '{{ invocation_id }}'),
            status = 'SUCCESS'
        where 
            invocation_id = '{{ invocation_id }}'
            and model = '{{ model_ref.identifier }}'
            and status = 'RUNNING'


    {% endif %}
{% endmacro %}

