$some_time = Timestamp("2000-01-10T08:00:00.000000Z");
SELECT
    *
FROM
    `/Root/t1`
WHERE
    (cast(c as Timestamp?) > $some_time)
