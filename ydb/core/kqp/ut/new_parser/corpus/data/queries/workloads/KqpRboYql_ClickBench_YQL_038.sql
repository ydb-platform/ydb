$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
$to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
$round = ($x,$y) -> {return $x;};
PRAGMA TablePathPrefix = '/Root';
SELECT Title, COUNT(*) AS PageViews
FROM `/Root/hits`
WHERE
    CounterID = 62 AND EventDate >= Date('2013-07-01') AND EventDate <= Date('2013-07-31') AND DontCountHits == 0
    AND IsRefresh == 0 AND Title <> ''
GROUP BY Title ORDER BY PageViews DESC LIMIT 10;
