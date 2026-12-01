

-- ============================================================
-- MODEL: TEST
-- PURPOSE: Explore native dbt Jinja context variables
-- ============================================================

SELECT

    -- Unique ID for this dbt command execution.
    '{{ invocation_id }}' AS INVOCATION_ID,

    -- Timestamp when this command started.
    '{{ run_started_at }}' AS RUN_STARTED_AT,

    -- Complete command executed from the terminal.
    '{{ invocation_args_dict["invocation_command"] }}'
        AS INVOCATION_COMMAND,

    -- Active dbt profile.
    '{{ target.profile_name }}' AS PROFILE_NAME,

    -- Active environment.
    '{{ target.name }}' AS TARGET_NAME,

    -- Connected Snowflake username.
    '{{ target.user }}' AS TARGET_USER,

    -- Installed dbt version.
    '{{ dbt_version }}' AS DBT_VERSION;