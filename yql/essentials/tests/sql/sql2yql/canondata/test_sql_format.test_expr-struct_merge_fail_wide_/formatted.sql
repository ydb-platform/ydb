/* custom error:StructIntersection field 'x' changes type in language version 2026.03 */
PRAGMA StructMergeFix = 'fail';

SELECT
    StructIntersection(<|x: 1|>, <|x: 2l|>)
;
