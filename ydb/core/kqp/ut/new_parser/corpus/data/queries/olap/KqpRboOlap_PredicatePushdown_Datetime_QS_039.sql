SELECT * FROM `/Root/foo`
    WHERE
CAST(dt AS Timestamp) <= (CAST('1998-12-01' AS Date) - Interval("P100D"));
