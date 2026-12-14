$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
$to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
$round = ($x,$y) -> {return $x;};
PRAGMA TablePathPrefix = '/Root';
SELECT UserID, m, SearchPhrase, COUNT(*) as cnt
FROM `/Root/hits` GROUP BY UserID, DateTime::GetMinute(Cast(EventTime as Timestamp)) AS m, SearchPhrase ORDER BY cnt DESC LIMIT 10;
