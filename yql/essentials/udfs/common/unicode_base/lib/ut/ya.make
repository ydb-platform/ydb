UNITTEST_FOR(yql/essentials/udfs/common/unicode_base/lib)

SRCS(
    strip_ut.cpp
)

PEERDIR(
    yql/essentials/minikql/computation/no_llvm
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
