DELETE FROM {{physical_table}} AS t
WHERE CAST(t.timestamp AS DATE) <= CAST({{cutoff_ts}} AS DATE)
  AND t.timestamp < {{cutoff_ts}}
{{rolling_case_guard}}
{{pinned_mocker_guard}}
{{active_replay_guard}};
