/* custom error:Failed to unwrap empty optional */
PRAGMA StructMergeFix = 'legacy';

SELECT
    StructUnion(<|x: Nothing(Int32?)|>, <|x: 12345|>)
;
