/* custom error:TestBit with a string argument changes behavior in language version 2026.03 */
PRAGMA TestBitStringSemantics = 'fail';

SELECT
    TestBit(Nothing(Utf8?), 0)
;
