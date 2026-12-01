
{#
    PURPOSE:
    Capture individual dbt execution results and store
    them in the Snowflake DBT_RESULTS audit table.
#}


{# Convert values into safely escaped Snowflake SQL literals. #}
{% macro audit_sql_literal(value) -%}

    {%- if value is none -%}
        NULL
    {%- else -%}
        '{{ value | string | replace("\\", "\\\\") | replace("'", "''") }}'
    {%- endif -%}

{%- endmacro %}


{% macro log_dbt_results(results) %}

    {# Execute database operations only during actual execution. #}
    {% if execute %}

        {# Process every dbt execution result. #}
        {% for run_result in results %}

            {% set node = run_result.node %}
            {% set adapter_response = run_result.adapter_response or {} %}
            {% set timing = run_result.timing or [] %}

            {# Extract execution timestamps when available. #}
            {% set started_at = none %}
            {% set completed_at = none %}

            {% if timing | length > 0 %}
                {% set started_at = timing[0].started_at %}
                {% set completed_at = timing[-1].completed_at %}
            {% endif %}

            {# Explicitly interpret dbt's naive timestamps as UTC. #}
            {% set started_at_utc = none %}
            {% set completed_at_utc = none %}

            {% if started_at is not none %}
                {% if started_at.tzinfo is none %}
                    {% set started_at_utc = modules.pytz.utc.localize(started_at) %}
                {% else %}
                    {% set started_at_utc = started_at.astimezone(modules.pytz.utc) %}
                {% endif %}
            {% endif %}

            {% if completed_at is not none %}
                {% if completed_at.tzinfo is none %}
                    {% set completed_at_utc = modules.pytz.utc.localize(completed_at) %}
                {% else %}
                    {% set completed_at_utc = completed_at.astimezone(modules.pytz.utc) %}
                {% endif %}
            {% endif %}

            {# Construct the fully qualified Snowflake relation. #}
            {% set relation_name = none %}

            {% if node.database and node.schema and node.alias %}
                {% set relation_name =
                    node.database ~ '.' ~ node.schema ~ '.' ~ node.alias %}
            {% endif %}

            {# Preserve useful execution metadata as JSON. #}
            {% set result_dict = run_result.to_dict() %}

            {% set result_details = {
                'thread_id': result_dict.get('thread_id'),
                'timing': result_dict.get('timing'),
                'adapter_response': result_dict.get('adapter_response'),
                'message': result_dict.get('message'),
                'failures': result_dict.get('failures')
            } | tojson %}

            {% set query %}

                INSERT INTO BTC_DEV.AUDIT.DBT_RESULTS (

                    INVOCATION_ID,
                    UNIQUE_ID,
                    MODEL_NAME,
                    RESOURCE_TYPE,
                    DATABASE_NAME,
                    SCHEMA_NAME,
                    RELATION_NAME,
                    STATUS,
                    EXECUTION_TIME_SECONDS,
                    STARTED_AT,
                    COMPLETED_AT,
                    ROWS_AFFECTED,
                    QUERY_ID,
                    MESSAGE,
                    FAILURES,
                    RESULT_DETAILS

                )

                SELECT

                    {{ audit_sql_literal(invocation_id) }},
                    {{ audit_sql_literal(node.unique_id) }},
                    {{ audit_sql_literal(node.name) }},
                    {{ audit_sql_literal(node.resource_type) }},
                    {{ audit_sql_literal(node.database) }},
                    {{ audit_sql_literal(node.schema) }},
                    {{ audit_sql_literal(relation_name) }},
                    {{ audit_sql_literal(run_result.status) }},

                    {{ run_result.execution_time
                       if run_result.execution_time is not none else 'NULL' }},

                    {# Parse an explicitly UTC timestamp. #}
                    {% if started_at_utc is not none %}
                        TRY_TO_TIMESTAMP_TZ(
                            {{ audit_sql_literal(started_at_utc.isoformat(timespec='microseconds')) }},
                            'YYYY-MM-DD"T"HH24:MI:SS.FF6TZH:TZM'
                        )
                    {% else %}
                        CAST(NULL AS TIMESTAMP_TZ(9))
                    {% endif %},

                    {% if completed_at_utc is not none %}
                        TRY_TO_TIMESTAMP_TZ(
                            {{ audit_sql_literal(completed_at_utc.isoformat(timespec='microseconds')) }},
                            'YYYY-MM-DD"T"HH24:MI:SS.FF6TZH:TZM'
                        )
                    {% else %}
                        CAST(NULL AS TIMESTAMP_TZ(9))
                    {% endif %},

                    {{ adapter_response.get('rows_affected')
                       if adapter_response.get('rows_affected') is not none else 'NULL' }},

                    {{ audit_sql_literal(adapter_response.get('query_id')) }},
                    {{ audit_sql_literal(run_result.message) }},

                    {{ run_result.failures
                       if run_result.failures is not none else 'NULL' }},

                    PARSE_JSON(
                        {{ audit_sql_literal(result_details) }}
                    );

            {% endset %}

            {# Insert the current resource's audit record. #}
            {% do run_query(query) %}

        {% endfor %}

    {% endif %}

    {{ return('') }}

{% endmacro %}
