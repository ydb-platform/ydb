UPSERT INTO `TestTable` (Key, Value1) VALUES
    (1u, "First"),
    (2u, "Second");
SELECT * FROM `TestTable` WHERE Key = 1u;
