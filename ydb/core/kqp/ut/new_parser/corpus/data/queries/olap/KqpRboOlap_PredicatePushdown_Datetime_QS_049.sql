SELECT * FROM `/Root/foo`
    WHERE
dtm64 <= (DateTime64('1998-12-01T15:30:00Z') - Interval("P100D"));
