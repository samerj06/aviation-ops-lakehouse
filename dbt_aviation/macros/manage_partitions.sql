{% macro postgres__create_table_as(temporary, relation, sql) -%}
    {%- set unlogged = config.get('unlogged', default=false) -%}
    {%- set sql_header = config.get('sql_header', none) -%}
    {%- set partition_col = config.get('partition_by_column', default=none) -%}

    {{ sql_header if sql_header is not none }}

    {%- if temporary or partition_col is none -%}
        create {% if temporary -%}
            temporary
        {%- elif unlogged -%}
            unlogged
        {%- endif %} table {{ relation }}
        as (
            {{ sql }}
        );
    {%- else -%}
        {%- set stg_name = '_dbt_part_stg_' ~ relation.identifier -%}
        drop table if exists "{{ stg_name }}";
        create temporary table "{{ stg_name }}" as (
            {{ sql }}
        );
        create table {{ relation }} (
            like "{{ stg_name }}"
        ) partition by range ("{{ partition_col }}");
        alter table {{ relation }} alter column "{{ partition_col }}" set not null;
        {{ ensure_model_partitions(relation, partition_col, days_ahead=7, staging_temp_table=stg_name) }}
        insert into {{ relation }} select * from "{{ stg_name }}";
        drop table "{{ stg_name }}";
    {%- endif -%}
{%- endmacro %}


{% macro ensure_model_partitions(relation, partition_column='snapshot_ts_utc', days_ahead=7, staging_temp_table=none) -%}
do $part$
declare
    v_schema text := '{{ relation.schema }}';
    v_table text := '{{ relation.identifier }}';
    v_part_col text := '{{ partition_column }}';
    v_days_ahead integer := {{ days_ahead | int }};
    v_stg_temp text := {% if staging_temp_table is not none %}'{{ staging_temp_table }}'{% else %}null{% endif %};
    v_relkind "char";
    v_parent_oid oid;
    v_day date;
    v_part_name text;
    v_clean_name text;
    v_bound_start text;
    v_bound_end text;
    v_child record;
    v_idx record;
begin
    select c.oid, c.relkind
    into v_parent_oid, v_relkind
    from pg_class c
    join pg_namespace n on n.oid = c.relnamespace
    where n.nspname = v_schema
      and c.relname = v_table;

    if v_parent_oid is null then
        return;
    end if;

    -- Auto-migrate legacy Tier 1 unpartitioned heap tables in-place before MERGE runs
    if v_relkind = 'r' then
        for v_idx in
            select i.relname as idx_name
            from pg_index ix
            join pg_class i on i.oid = ix.indexrelid
            where ix.indrelid = v_parent_oid
              and not ix.indisprimary
        loop
            execute format('drop index if exists %I.%I', v_schema, v_idx.idx_name);
        end loop;

        execute format(
            'alter table %I.%I rename to %I',
            v_schema,
            v_table,
            v_table || '_legacy_unpart'
        );
        execute format(
            'create table %I.%I (like %I.%I including defaults) partition by range (%I)',
            v_schema,
            v_table,
            v_schema,
            v_table || '_legacy_unpart',
            v_part_col
        );
        execute format(
            'alter table %I.%I alter column %I set not null',
            v_schema,
            v_table,
            v_part_col
        );

        select c.oid into v_parent_oid
        from pg_class c
        join pg_namespace n on n.oid = c.relnamespace
        where n.nspname = v_schema and c.relname = v_table;

        for v_day in
            execute format(
                'select distinct (date_trunc(''day'', %I at time zone ''UTC''))::date '
                'from %I.%I where %I is not null',
                v_part_col,
                v_schema,
                v_table || '_legacy_unpart',
                v_part_col
            )
        loop
            v_part_name := v_table || '_p' || to_char(v_day, 'YYYYMMDD');
            v_bound_start := to_char(v_day, 'YYYY-MM-DD') || ' 00:00:00+00';
            v_bound_end := to_char(v_day + 1, 'YYYY-MM-DD') || ' 00:00:00+00';
            execute format(
                'create table if not exists %I.%I partition of %I.%I '
                'for values from (%L) to (%L)',
                v_schema,
                v_part_name,
                v_schema,
                v_table,
                v_bound_start,
                v_bound_end
            );
        end loop;

        execute format(
            'insert into %I.%I select * from %I.%I',
            v_schema,
            v_table,
            v_schema,
            v_table || '_legacy_unpart'
        );
        execute format('drop table %I.%I', v_schema, v_table || '_legacy_unpart');
        execute format(
            'create unique index if not exists %I on %I.%I (event_hash, %I)',
            v_table || '_eh_ts_uidx',
            v_schema,
            v_table,
            v_part_col
        );
        execute format(
            'create index if not exists %I on %I.%I (%I)',
            v_table || '_ts_idx',
            v_schema,
            v_table,
            v_part_col
        );
    end if;

    -- Normalize any __dbt_tmp_ child partition names left after a dbt --full-refresh swap
    if v_table not like '%\_\_dbt\_tmp' escape '\' then
        for v_child in
            select c.relname
            from pg_inherits i
            join pg_class c on c.oid = i.inhrelid
            where i.inhparent = v_parent_oid
              and c.relname like v_table || '\_\_dbt\_tmp\_p%' escape '\'
        loop
            v_clean_name := replace(v_child.relname, '__dbt_tmp_p', '_p');
            if to_regclass(format('%I.%I', v_schema, v_clean_name)) is null then
                execute format(
                    'alter table %I.%I rename to %I',
                    v_schema,
                    v_child.relname,
                    v_clean_name
                );
            end if;
        end loop;
    end if;

    -- Provision rolling [today - 2, today + days_ahead] plus all dates in raw.opensky_states
    create temporary table if not exists _dbt_target_part_dates (part_day date primary key);
    truncate table _dbt_target_part_dates;

    insert into _dbt_target_part_dates (part_day)
    select gs::date
    from generate_series(
        (now() at time zone 'UTC')::date - 2,
        (now() at time zone 'UTC')::date + v_days_ahead,
        interval '1 day'
    ) as gs
    on conflict do nothing;

    if to_regclass('raw.opensky_states') is not null then
        insert into _dbt_target_part_dates (part_day)
        select to_date(substring(c.relname from '([0-9]{8})$'), 'YYYYMMDD')
        from pg_inherits i
        join pg_class c on c.oid = i.inhrelid
        where i.inhparent = 'raw.opensky_states'::regclass
          and c.relname ~ '_p[0-9]{8}$'
        on conflict do nothing;
    end if;

    if v_stg_temp is not null and to_regclass(format('pg_temp.%I', v_stg_temp)) is not null then
        execute format(
            'insert into _dbt_target_part_dates (part_day) '
            'select distinct (date_trunc(''day'', %I at time zone ''UTC''))::date '
            'from %I where %I is not null on conflict do nothing',
            v_part_col,
            v_stg_temp,
            v_part_col
        );
    end if;

    for v_day in select part_day from _dbt_target_part_dates order by part_day loop
        v_part_name := v_table || '_p' || to_char(v_day, 'YYYYMMDD');
        v_bound_start := to_char(v_day, 'YYYY-MM-DD') || ' 00:00:00+00';
        v_bound_end := to_char(v_day + 1, 'YYYY-MM-DD') || ' 00:00:00+00';

        execute format(
            'create table if not exists %I.%I partition of %I.%I '
            'for values from (%L) to (%L)',
            v_schema,
            v_part_name,
            v_schema,
            v_table,
            v_bound_start,
            v_bound_end
        );
    end loop;
end
$part$;
{%- endmacro %}


{% macro ensure_pipeline_metrics_table() -%}
create schema if not exists raw;
create table if not exists raw.pipeline_run_metrics (
    metric_id bigserial primary key,
    run_id varchar(64) not null,
    component varchar(32) not null,
    provider varchar(32),
    status varchar(16) not null,
    api_latency_ms double precision,
    rows_valid integer not null default 0,
    rows_quarantined integer not null default 0,
    quarantine_rate double precision not null default 0.0,
    rows_read integer not null default 0,
    rows_inserted integer not null default 0,
    copy_duration_ms double precision,
    copy_rows_per_sec double precision,
    dbt_build_ms double precision,
    source_freshness_ok boolean,
    alert_triggered boolean not null default false,
    alert_reasons text,
    error_message text,
    recorded_at_utc timestamptz not null default now()
);
{%- endmacro %}
