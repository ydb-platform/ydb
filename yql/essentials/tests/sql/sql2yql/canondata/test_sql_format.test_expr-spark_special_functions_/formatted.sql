SELECT
    Spark::array() AS empty_array,
    Spark::array(1, NULL, 2) AS items,
    Spark::concat('a'u, 'b'u, 'c'u) AS joined,
    Spark::concat(NULL, NULL) AS missing,
    Spark::coalesce(1) AS one,
    Spark::coalesce(NULL, 2) AS fallback
;
