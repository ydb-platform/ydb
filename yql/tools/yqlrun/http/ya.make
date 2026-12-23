YQL_LIBRARY()

SET(YQL_COMPLETION_STATIC_SERVICE yql/essentials/sql/v1/ide/completion/name/service/static)

INCLUDE(ya.make.inc)

END()

RECURSE(
    common
    impl
)
