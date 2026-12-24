#include <ydb/services/udf_store/wasm/abi/native_host_abi.h>

#include <library/cpp/http/simple/http_client.h>
#include <util/stream/mem.h>
#include <util/string/cast.h>
#include <util/system/env.h>

#include <cstring>

namespace {
TYdbWasmMemoryV1 Memory = nullptr;
}   // namespace

extern "C" __attribute__((visibility("default"))) void YdbWasmBindMemoryV1(TYdbWasmMemoryV1 memory) {
    Memory = memory;
}

// The example only contacts a test server explicitly selected by the host.
// The guest cannot supply a network destination. mock:// works offline.
extern "C" __attribute__((visibility("default"))) int64_t native_http_get(
    WAVM::Runtime::ContextRuntimeData*, uint64_t urlOffset, uint32_t length, uint64_t outOffset, uint32_t capacity) {
    if (!Memory) {
        return -1;
    }
    const auto* data = static_cast<const char*>(Memory(urlOffset, length));
    auto* out = static_cast<char*>(Memory(outOffset, capacity));
    if (!data || !out) {
        return -1;
    }
    const TStringBuf url(data, length);
    try {
        TMemoryOutput body(out, capacity);
        uint32_t code = 200;
        if (url == "mock://ok") {
            body << "hello-from-native-http";
        } else if (url.StartsWith("mock://echo/")) {
            const auto payload = url.SubStr(12);
            if (payload.size() > capacity) {
                return -3;
            }
            // Guest input and output buffers may overlap.
            std::memmove(out, payload.data(), payload.size());
            return (static_cast<int64_t>(code) << 32) | payload.size();
        } else if (url == "http://localhost/") {
            const auto port = FromString<ui16>(GetEnv("YDB_TEST_NATIVE_HTTP_PORT"));
            TKeepAliveHttpClient client("127.0.0.1", port, TDuration::Seconds(2), TDuration::Seconds(5));
            code = client.DoGet("/", &body);
        } else {
            return -2;
        }
        return (static_cast<int64_t>(code) << 32) | (capacity - body.Avail());
    } catch (...) {
        return -3;
    }
}
