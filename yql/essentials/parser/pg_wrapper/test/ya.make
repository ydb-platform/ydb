IF (NOT OPENSOURCE)

PY3TEST()

TEST_SRCS(
    test_compare_catalog_oids.py
    test_doc.py
)

IF (SANITIZER_TYPE OR WITH_VALGRIND)
    TIMEOUT(1800)
    SIZE(LARGE)
    TAG(ya:fat sb:ttl=2)
ELSE()
    TIMEOUT(600)
    SIZE(MEDIUM)
    TAG(sb:ttl=2)
ENDIF()

REQUIREMENTS(
    cpu:4
    ram:32
)

DATA(
    arcadia/yql/essentials/parser/pg_catalog/ya.make
    arcadia/yql/essentials/parser/pg_wrapper/compare_catalog_oids.py
    arcadia/yql/essentials/parser/pg_wrapper/postgresql/src/include/catalog
    arcadia/yql/essentials/docs/ru/_includes/pg_functions.md
    arcadia/yql/essentials/cfg/udf_test
)

PEERDIR(
    yql/essentials/tests/common/test_framework
)

DEPENDS(
    yql/essentials/tools/minirun
    yql/essentials/udfs/common/re2
)

END()

ENDIF()
