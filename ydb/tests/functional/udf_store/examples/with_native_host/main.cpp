#include <ydb/services/udf_store/wasm/abi/bridge.h>
#include <ydb/services/udf_store/wasm/abi/udf_cpp_abi.h>

using namespace NYdb::NUdfStore::NAbi;

extern "C" __attribute__((import_module("native_math"), import_name("host_add"))) int64_t host_add(int64_t, int64_t);

extern "C" __attribute__((visibility("default"))) void udf_add(TExpressionContext*, uint64_t* result, uint64_t left, uint64_t right) {
    *result = MakeInt64(host_add(BridgeGetInt64(left), BridgeGetInt64(right))).Release();
}
