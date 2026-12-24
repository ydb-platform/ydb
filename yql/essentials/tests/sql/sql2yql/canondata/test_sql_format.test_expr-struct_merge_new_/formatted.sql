PRAGMA StructMergeFix = 'new';

$l = <|empty: Nothing(Int32?), n: NULL, nested: Just(Nothing(Int32?)), pg: Nothing(PgInt4), s: 'left'|>;
$r = <|empty: 12345, n: 1, nested: 2, pg: 3, s: Unwrap(Nothing(Int32?), 'right evaluated')|>;

SELECT
    StructUnion($l, $r) AS u,
    StructIntersection($l, $r) AS i,
    StructUnion(<||>, $l) AS rightOnly,
    StructUnion(<|x: 1|>, <|x: 2l|>, ($_, $_a, $b) -> (Unwrap($b))) AS custom
;
