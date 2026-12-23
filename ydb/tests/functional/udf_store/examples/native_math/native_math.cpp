#include <ydb/services/udf_store/wasm/abi/native_host_abi.h>

extern "C" __attribute__((visibility("default"))) uint64_t native_add(WAVM::Runtime::ContextRuntimeData*, uint64_t a, uint64_t b) {
    return a + b;
}

extern "C" __attribute__((visibility("default"))) uint64_t native_sub(WAVM::Runtime::ContextRuntimeData*, uint64_t a, uint64_t b) {
    return a - b;
}
