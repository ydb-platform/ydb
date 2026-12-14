REPLACE INTO `KeyValue` (Key, Value) VALUES
    (3u,   "Three"),
    (4u,   "Four"),
    (10u,  "Ten"),
    (NULL, "Null Value");

REPLACE INTO `Test` (Group, Name, Amount, Comment) VALUES
    (1u, "Jack",     100500ul, "Just Jack"),
    (3u, "Harry",    5600ul,   "Not Potter"),
    (3u, "Joshua",   8202ul,   "Very popular name in GB"),
    (3u, "Muhammad", 887773ul, "Also very popular name in GB"),
    (4u, "Hugo",     77,       "Boss");

REPLACE INTO `/Root/SecondaryKeys` (Key, Fk, Value) VALUES
    (1,    1,    "Payload1"),
    (2,    2,    "Payload2"),
    (5,    5,    "Payload5"),
    (NULL, 6,    "Payload6"),
    (7,    NULL, "Payload7"),
    (NULL, NULL, "Payload8");

REPLACE INTO `/Root/SecondaryComplexKeys` (Key, Fk1, Fk2, Value) VALUES
    (1,    1,    "Fk1", "Payload1"),
    (2,    2,    "Fk2", "Payload2"),
    (5,    5,    "Fk5", "Payload5"),
    (NULL, 6,    "Fk6", "Payload6"),
    (7,    NULL, "Fk7", "Payload7"),
    (NULL, NULL, NULL,  "Payload8");

REPLACE INTO `/Root/SecondaryWithDataColumns` (Key, Index2, Value) VALUES
    ("Primary1", "Secondary1", "Value1");
