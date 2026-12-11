SELECT * FROM `/Root/foo`
    WHERE
cast(dt as Timestamp) < (Date("1995-01-01") + Interval("P365D"));
