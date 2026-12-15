SELECT
    d,
FROM
    `/Root/t1` as t1
WHERE
    t1.d is not distinct from "some_str";
