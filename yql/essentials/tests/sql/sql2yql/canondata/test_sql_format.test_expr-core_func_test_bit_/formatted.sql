SELECT
    TestBit(' ', 4) AS bit4,
    TestBit(' ', 5) AS bit5,
    TestBit(""u, 0) AS empty_utf8,
    TestBit("ax"u, 12) AS second_byte,
    TestBit('x', 8) AS past_end,
    TestBit(Just('x'), 8) AS optional_past_end,
    TestBit(Just("x"u), 3) AS optional_utf8,
    TestBit(Nothing(String?), 0) AS absent_string,
    TestBit(1u, 0) AS integer,
    TestBit(Just(1u), 0) AS optional_integer
;
