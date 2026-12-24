#include <ydb/services/udf_store/wasm/abi/bridge.h>
#include <ydb/services/udf_store/wasm/abi/udf_cpp_abi.h>

using namespace NYdb::NUdfStore::NAbi;

extern "C" __attribute__((import_module("native_http"), import_name("host_http_get"))) int64_t host_http_get(
    uint64_t url, uint32_t length, uint64_t output, uint32_t capacity);

extern "C" __attribute__((visibility("default"))) void http_get(TExpressionContext* context, uint64_t* result, uint64_t arg) {
    const TBridgeString url(arg, false);
    constexpr uint32_t capacity = 4096;
    auto* out = AllocateBytes(context, capacity);
    const auto response = host_http_get(url.EnsureInCompartment(), url.Len(), reinterpret_cast<uint64_t>(out), capacity);
    const auto size = static_cast<uint32_t>(response);
    if ((response >> 32) != 200 || size > capacity) {
        ThrowException("http_get: native host request failed");
        return;
    }
    *result = MakeString(out, size).Release();
}
