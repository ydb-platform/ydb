SELECT * FROM `/Root/foo`
    WHERE
CAST(dt AS Timestamp64) <= (CAST('1998-12-01' AS Date) - Interval("P100D"));
