SELECT * FROM `/Root/foo`
    WHERE
dt32 <= (CAST('1998-12-01' AS Date) - Interval("P100D"));
