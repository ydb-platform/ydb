$l = <|wide: 1, opt: Just(2), nested: Just(Just(3)), nullRight: 4, pg: 5p, a: Nothing(Int32?)|>;
$r = <|wide: 11l, opt: 12, nested: 13, nullRight: NULL, pg: Nothing(PgInt8), b: Just(6)|>;

SELECT
    StructUnion($l, $r) AS u,
    StructIntersection($l, $r) AS i
;

$first = <|x: Nothing(Int32?), y: 1, a: Nothing(Int32?)|>;
$second = <|x: 2, y: Just(3), b: 4|>;

SELECT
    StructDifference($first, $second) AS lr,
    StructDifference($second, $first) AS rl,
    StructSymmetricDifference($first, $second) AS sym,
    StructSymmetricDifference($second, $first) AS rev
;
