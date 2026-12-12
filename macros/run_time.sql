{# Run time = newest fetched_at across the raw tables, so a rebuild without new data gives the same results.
   With var window_end set, run time is that instant instead, so runs taken at different times cover the same window. #}
{% macro run_time() %}
{%- if var('window_end', none) -%}
{{ window_end() }}
{%- else -%}
(
    select max(fetched_at)::timestamptz from (
        select fetched_at from {{ source('raw', 'raw_commits') }}
        union all select fetched_at from {{ source('raw', 'raw_pull_requests') }}
        union all select fetched_at from {{ source('raw', 'raw_pr_reviews') }}
        union all select fetched_at from {{ source('raw', 'raw_releases') }}
    )
)
{%- endif -%}
{% endmacro %}

{% macro window_start() %}'{{ var("window_start") }}'::timestamptz{% endmacro %}

{% macro window_end() %}'{{ var("window_end") }}'::timestamptz{% endmacro %}

{# True when an event happened before the window end (always true with no window_end). #}
{% macro before_end(ts) -%}
{%- if var('window_end', none) -%}({{ ts }}) < {{ window_end() }}{%- else -%}true{%- endif -%}
{%- endmacro %}

{# A timestamp as it stood at the window end: null if it happened at or after the end. #}
{% macro as_of_end(ts) -%}
{%- if var('window_end', none) -%}case when ({{ ts }}) < {{ window_end() }} then {{ ts }} end{%- else -%}{{ ts }}{%- endif -%}
{%- endmacro %}
