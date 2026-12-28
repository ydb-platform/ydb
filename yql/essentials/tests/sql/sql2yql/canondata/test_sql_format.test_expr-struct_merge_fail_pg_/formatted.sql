/* custom error:StructUnion field 'x' changes type in language version 2026.03 */
PRAGMA StructMergeFix = 'fail';

SELECT
    StructUnion(<|x: 1p|>, <|x: Nothing(PgInt8)|>)
;
