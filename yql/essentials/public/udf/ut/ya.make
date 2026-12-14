UNITTEST_FOR(yql/essentials/public/udf)

SRCS(
    sanitizer_utils_ut.cpp
    udf_counter_ut.cpp
    udf_value_ut.cpp
    udf_data_type_ut.cpp
    udf_registrator_ut.cpp
    udf_value_builder_ut.cpp
    udf_type_printer_ut.cpp
    udf_type_inspection_ut.cpp
)

YQL_CURRENT_ABI_VERSION()

PEERDIR(
    yql/essentials/utils
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

END()
