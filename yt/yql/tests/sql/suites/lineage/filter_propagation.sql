USE plato;

INSERT INTO OutputAggregateWindow
SELECT key, COUNT(*) AS count, ROW_NUMBER() OVER () AS number
FROM Input WHERE value = 'abc' GROUP BY key;

INSERT INTO OutputUnion
SELECT key FROM (
    SELECT * FROM Input WHERE subkey = '1'
    UNION ALL SELECT * FROM OtherInput WHERE subkey = '3'
) WHERE value = 'abc';
