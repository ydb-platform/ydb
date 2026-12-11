--!syntax_v1
$data = SELECT 1u AS Key, 1u AS Value;
UPDATE T1 ON SELECT Key, Value FROM $data;
DELETE FROM T2 WHERE Key = 1;
