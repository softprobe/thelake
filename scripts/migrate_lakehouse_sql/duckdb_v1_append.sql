INSERT INTO {{db}}.{{table}} ({{columns}})
{{source}} EXCEPT ALL {{destination}};
