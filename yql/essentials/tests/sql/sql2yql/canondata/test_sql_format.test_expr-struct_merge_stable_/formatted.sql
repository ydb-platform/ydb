PRAGMA StructMergeFix = 'fail';

$l = <|x: Nothing(Int32?), y: 1, a: Nothing(Int32?)|>;
$r = <|x: 2, y: Just(3), b: 4|>;

SELECT
    StructDifference($l, $r) AS lr,
    StructDifference($r, $l) AS rl,
    StructSymmetricDifference($l, $r) AS sym,
    StructSymmetricDifference($r, $l) AS rev
;

$left = <|x: Nothing(Int32?), y: NULL, z: Just(Nothing(Int32?)), p: Nothing(PgInt4), w: 1l|>;
$right = <|x: Just(1), y: NULL, z: Just(Just(2)), p: 3p, w: 2|>;

SELECT
    StructUnion($left, $right) AS u,
    StructIntersection($left, $right) AS i,
    StructIntersection($l, $r, ($_, $_a, $b) -> (Unwrap($b))) AS custom
;
