SELECT * FROM `/Root/foo`
    WHERE
ts64 >= (Timestamp64("1970-01-01T00:00:03.000001Z") - Interval("P100D"));
