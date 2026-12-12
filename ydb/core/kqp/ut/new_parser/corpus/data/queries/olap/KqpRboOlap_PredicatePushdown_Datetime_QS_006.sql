SELECT * FROM `/Root/foo`
    WHERE
CAST(dt32 AS Timestamp64) <= (CAST('1998-12-01' AS Date32) - Interval64("P100D"));
