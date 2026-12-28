$globalKey = 1;

INSERT INTO `/Root/Rows` (rowKey, v1, v2) VALUES
    (1u, 1u, 1u),
    (2u, 2u, 2u),
    (3u, 3u, 3u);

INSERT INTO `/Root/GlobalKeyToRows` (globalKey, rowKey) VALUES
    ($globalKey, 1u),
    ($globalKey, 2u),
    ($globalKey + 1, 3u);
