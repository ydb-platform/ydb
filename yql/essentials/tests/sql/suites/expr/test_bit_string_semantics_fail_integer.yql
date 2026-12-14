PRAGMA TestBitStringSemantics = 'fail';

SELECT
    TestBit(1u, 0) AS set_bit,
    TestBit(1u, 1) AS clear_bit,
    TestBit(Just(1u), 0) AS optional_integer,
    TestBit(Nothing(Uint32?), 0) AS absent_integer
;
