UNITTEST_FOR(ydb/core/tx/replication/service)

SIZE(SMALL)

PEERDIR(
    ydb/core/scheme_types
    ydb/core/tx/datashard
    library/cpp/digest/md5
    library/cpp/json/yson
    library/cpp/string_utils/base64
    yql/essentials/minikql/dom
    ydb/public/api/protos
    yql/essentials/public/decimal
    yql/essentials/types/binary_json
    yql/essentials/types/binary_json/dom
    yql/essentials/types/dynumber
    ydb/core/testlib/pg
    yql/essentials/public/udf/service/exception_policy
    library/cpp/testing/unittest
)

SRCS(
    json_change_record_ut.cpp
)

GENERATE_ENUM_SERIALIZATION(ydb/public/api/protos/ydb_value.pb.h)

YQL_LAST_ABI_VERSION()

END()
