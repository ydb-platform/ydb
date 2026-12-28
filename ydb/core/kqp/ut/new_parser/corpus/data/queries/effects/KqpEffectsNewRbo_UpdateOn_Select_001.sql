$to_update = (
    SELECT Key, "Updated" as Value1, (Value2 + 5) as Value2
    FROM `/Root/TwoShard`
    WHERE Value2 >= 0
);
UPDATE `/Root/TwoShard` ON SELECT * FROM $to_update;
