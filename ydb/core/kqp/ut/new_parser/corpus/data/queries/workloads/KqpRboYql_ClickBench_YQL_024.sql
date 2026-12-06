$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
$to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
$round = ($x,$y) -> {return $x;};
PRAGMA TablePathPrefix = '/Root';
SELECT AdvEngineID, COUNT(*) as cnt FROM `/Root/hits` WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY cnt DESC;
