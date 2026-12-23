DLL(native_http_host)

SRCS(
    native_http.cpp
)

PEERDIR(
    ydb/services/udf_store/wasm/abi
    library/cpp/http/simple
)

END()
