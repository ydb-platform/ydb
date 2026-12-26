#include <ydb/public/api/protos/ydb_discovery.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>

#include <grpcpp/support/client_interceptor.h>
#include <grpcpp/support/byte_buffer.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <util/stream/file.h>
#include <util/system/env.h>

#include <atomic>
#include <iostream>
#include <mutex>
#include <string_view>
#include <vector>

namespace {
using namespace grpc::experimental;

class TDiscoveryTrace final : public Interceptor {
public:
    explicit TDiscoveryTrace(unsigned id)
        : Id(id)
    {}

    void Intercept(InterceptorBatchMethods* methods) override {
        using Hook = InterceptionHookPoints;
        if (methods->QueryInterceptionHookPoint(Hook::PRE_SEND_MESSAGE)) {
            std::vector<grpc::Slice> slices;
            if (methods->GetSerializedSendMessage()->Dump(&slices).ok()) {
                std::string bytes;
                for (const auto& slice : slices) {
                    bytes.append(reinterpret_cast<const char*>(slice.begin()), slice.size());
                }
                Write("send", Base64Encode(bytes));
            }
        }
        if (methods->QueryInterceptionHookPoint(Hook::POST_RECV_STATUS)) {
            const auto code = methods->GetRecvStatus()->error_code();
            if (code != grpc::StatusCode::OK) {
                Write("error", std::to_string(static_cast<int>(code)));
            }
        }
        if (methods->QueryInterceptionHookPoint(Hook::POST_RECV_MESSAGE)) {
            if (const auto* response = static_cast<const Ydb::Discovery::ListEndpointsResponse*>(methods->GetRecvMessage())) {
                Write("recv", Base64Encode(response->SerializeAsString()));
            }
        }
        methods->Proceed();
    }

private:
    void Write(const char* type, std::string_view value) const {
        static std::mutex mutex;
        std::lock_guard lock(mutex);
        std::cout << "LP " << Id << ' ' << type << ' ' << value << std::endl;
    }

    const unsigned Id;
};

class TFactory final : public ClientInterceptorFactoryInterface {
public:
    Interceptor* CreateClientInterceptor(ClientRpcInfo* rpc) override {
        if (std::string_view(rpc->method()) == "/Ydb.Discovery.V1.DiscoveryService/ListEndpoints") {
            return new TDiscoveryTrace(++Sequence);
        }
        return nullptr;
    }

private:
    std::atomic<unsigned> Sequence{0};
};
} // namespace

int main() {
    // This standalone process creates just one driver, which owns its channels.
    static TFactory factory;
    grpc::experimental::RegisterGlobalClientInterceptorFactory(&factory);
    NYdb::TDriverConfig config;
    config.SetEndpoint(GetEnv("LP_ADDR")).SetDatabase(GetEnv("LP_DB"));
    if (const auto ca = GetEnv("LP_CA"); !ca.empty()) {
        config.UseSecureConnection(TFileInput(ca).ReadAll());
    }
    if (const auto token = GetEnv("YDB_TOKEN"); !token.empty()) {
        config.SetAuthToken(token);
    }
    NYdb::TDriver driver(config);
    std::cin.get();
    driver.Stop(true);
}
