SELECT count(*) FROM ({{destination}} EXCEPT ALL {{source}}) AS unexpected;
