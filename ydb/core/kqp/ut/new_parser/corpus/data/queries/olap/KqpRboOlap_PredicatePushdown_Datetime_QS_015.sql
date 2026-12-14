SELECT * FROM `/Root/foo`
    WHERE
dt <= dt - CAST(inter64 as Interval);
