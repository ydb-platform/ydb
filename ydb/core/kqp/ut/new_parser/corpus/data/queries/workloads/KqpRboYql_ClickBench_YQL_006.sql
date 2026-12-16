$to_decimal = ($x) -> { return cast($x as Decimal(12, 2)); };
$to_decimal_max_precision = ($x) -> { return cast($x as Decimal(35, 2)); };
$round = ($x,$y) -> {return $x;};
PRAGMA TablePathPrefix = '/Root';
SELECT key, AVG(length(Referer)) AS l, COUNT(*) AS c, MIN(Referer)
FROM `/Root/hits` WHERE Referer <> '' GROUP BY Url::CutWWW(Url::GetHost(Referer)) as key
HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25;
