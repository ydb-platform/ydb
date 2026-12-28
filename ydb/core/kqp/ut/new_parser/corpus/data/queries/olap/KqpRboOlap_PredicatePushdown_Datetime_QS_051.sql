SELECT * FROM `/Root/foo`
    WHERE
dtm <= (DateTime('1998-12-01T15:30:00Z') - Interval("P100D"));
