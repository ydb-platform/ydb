SELECT * FROM `/Root/foo`
    WHERE
(`dt`, `id`) >= (CAST('1998-12-01' AS Date) - Interval64("P100D"), 3);
