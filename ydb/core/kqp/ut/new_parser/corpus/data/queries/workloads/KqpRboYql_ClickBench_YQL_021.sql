$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
$to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
$round = ($x,$y) -> {return $x;};
PRAGMA TablePathPrefix = '/Root';
SELECT SearchPhrase, EventTime FROM `/Root/hits` WHERE SearchPhrase <> '' ORDER BY EventTime, SearchPhrase LIMIT 10;
