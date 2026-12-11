SELECT * FROM `/Root/foo`
    WHERE
dt <= (CAST('1998-12-01' AS Date32) - Interval64("P100D"));
