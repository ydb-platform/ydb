$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
$to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
$round = ($x,$y) -> {return $x;};
PRAGMA TablePathPrefix = '/Root';
SELECT Minute, COUNT(*) AS PageViews
FROM `/Root/hits`
WHERE
    CounterID = 62 AND CAST(EventDate AS Date) >= Date('2013-07-14') AND CAST(EventDate AS Date) <= Date('2013-07-15') AND IsRefresh == 0
    AND DontCountHits = 0
GROUP BY DateTime::ToSeconds(CAST(EventTime AS Timestamp))/60 As Minute ORDER BY Minute LIMIT 10;
