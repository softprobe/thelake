DELETE FROM {{physical_table}} AS t
WHERE CAST(t.timestamp AS DATE) <= CAST({{cutoff_ts}} AS DATE)
  AND t.timestamp < {{cutoff_ts}}
{{rolling_case_guard}}
{{pinned_mocker_guard}}
{{active_replay_guard}}
{{promoted_exp_guard}}
  AND (
    NULLIF(TRIM(COALESCE(CAST(t.attributes['sp_expiration_time'] AS VARCHAR), '')), '') IS NULL
    OR COALESCE(TRY_CAST(CAST(t.attributes['sp_expiration_time'] AS VARCHAR) AS BIGINT), 9223372036854775807) <= {{now_ms}}
    OR COALESCE(TRY_CAST(CAST(t.attributes['sp_expiration_time'] AS VARCHAR) AS TIMESTAMPTZ), TIMESTAMPTZ '9999-12-31 23:59:59+00') <= {{now_tz}}
  )
  AND (
    NULLIF(TRIM(COALESCE(CAST(t.attributes['sp.rec.expiration_ms'] AS VARCHAR), '')), '') IS NULL
    OR COALESCE(TRY_CAST(CAST(t.attributes['sp.rec.expiration_ms'] AS VARCHAR) AS BIGINT), 9223372036854775807) <= {{now_ms}}
    OR COALESCE(TRY_CAST(CAST(t.attributes['sp.rec.expiration_ms'] AS VARCHAR) AS TIMESTAMPTZ), TIMESTAMPTZ '9999-12-31 23:59:59+00') <= {{now_tz}}
  )
  AND COALESCE(CAST(t.attributes['sp_tags_json'] AS VARCHAR), '') NOT LIKE '%spPinnedNote%'
  AND COALESCE(CAST(t.attributes['sp.rec.tags_json'] AS VARCHAR), '') NOT LIKE '%spPinnedNote%';
