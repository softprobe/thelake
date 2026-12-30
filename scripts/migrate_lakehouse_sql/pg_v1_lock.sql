SELECT pg_try_advisory_xact_lock(hashtextextended('telemetry-v1:' || %s, 0));
