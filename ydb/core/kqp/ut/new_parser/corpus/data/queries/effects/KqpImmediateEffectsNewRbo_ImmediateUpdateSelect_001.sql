UPDATE t SET created_on = 11;
UPDATE t SET val = 'abc' WHERE created_on = 11;
-- TODO: Restore SELECT * after fixing RBO column order (id, val, created_on instead of created_on, id, val).
SELECT created_on, id, val FROM t;
