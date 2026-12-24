SELECT * FROM `/Root/foo`
    WHERE
dt32 <= (Date32('2001-01-01') - Interval("P100D"));
