LIBRARY()

SRCS(
    sql_backup.h
)

END()

RECURSE(
    impl
)

RECURSE_FOR_TESTS(
    ut
)
