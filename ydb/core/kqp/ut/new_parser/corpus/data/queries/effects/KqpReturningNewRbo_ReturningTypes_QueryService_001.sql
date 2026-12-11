--!syntax_v1
DELETE FROM KeyValue WHERE Key >= 2u RETURNING Key, Value;
