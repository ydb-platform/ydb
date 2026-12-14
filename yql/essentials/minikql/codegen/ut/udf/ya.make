DLL(unwind_test_udf)

YQL_STABLE_ABI_VERSION()

EXPORTS_SCRIPT(exports.exports)

SRCS(udf.cpp)

PEERDIR(yql/essentials/public/udf/support)

END()
