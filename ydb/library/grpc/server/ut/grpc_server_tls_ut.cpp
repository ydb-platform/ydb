#include <ydb/library/grpc/server/grpc_server.h>

#include <ydb/library/actors/interconnect/ut/lib/tls/tls.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>

#include <util/generic/scope.h>
#include <util/network/address.h>
#include <util/network/socket.h>

#include <openssl/err.h>
#include <openssl/ssl.h>

#include <memory>

namespace NYdbGrpc {
namespace {

void CheckHandshake(ui16 port, int tlsVersion, const char* group, int expectedKeyBits) {
    const std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> ctx(SSL_CTX_new(TLS_client_method()), SSL_CTX_free);
    UNIT_ASSERT(ctx);
    UNIT_ASSERT(SSL_CTX_set_min_proto_version(ctx.get(), tlsVersion));
    UNIT_ASSERT(SSL_CTX_set_max_proto_version(ctx.get(), tlsVersion));
    UNIT_ASSERT(SSL_CTX_set1_groups_list(ctx.get(), group));

    TSocket socket(TNetworkAddress("127.0.0.1", port), TDuration::Seconds(5));
    socket.SetSocketTimeout(5);

    const std::unique_ptr<SSL, decltype(&SSL_free)> ssl(SSL_new(ctx.get()), SSL_free);
    UNIT_ASSERT(ssl);
    UNIT_ASSERT(SSL_set_fd(ssl.get(), socket));
    constexpr unsigned char alpn[] = {2, 'h', '2'};
    UNIT_ASSERT_VALUES_EQUAL(SSL_set_alpn_protos(ssl.get(), alpn, sizeof(alpn)), 0);

    ERR_clear_error();
    const int result = SSL_connect(ssl.get());
    const int sslError = SSL_get_error(ssl.get(), result);
    char error[256];
    ERR_error_string_n(ERR_peek_last_error(), error, sizeof(error));
    ERR_clear_error();

    if (expectedKeyBits == 0) {
        // gRPC can close the connection without forwarding the TLS alert.
        UNIT_ASSERT_C(sslError == SSL_ERROR_SSL || sslError == SSL_ERROR_SYSCALL, group << ": " << error);
        return;
    }

    UNIT_ASSERT_VALUES_EQUAL_C(result, 1, group << ": " << error);
    UNIT_ASSERT_VALUES_EQUAL(SSL_version(ssl.get()), tlsVersion);

    const unsigned char* protocol = nullptr;
    unsigned int protocolLen = 0;
    SSL_get0_alpn_selected(ssl.get(), &protocol, &protocolLen);
    UNIT_ASSERT_VALUES_EQUAL(protocolLen, 2);
    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(reinterpret_cast<const char*>(protocol), protocolLen), "h2");

    EVP_PKEY* peerKey = nullptr;
    UNIT_ASSERT(SSL_get_peer_tmp_key(ssl.get(), &peerKey));
    const std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key(peerKey, EVP_PKEY_free);
    UNIT_ASSERT_VALUES_EQUAL(EVP_PKEY_base_id(key.get()), EVP_PKEY_EC);
    UNIT_ASSERT_VALUES_EQUAL(EVP_PKEY_bits(key.get()), expectedKeyBits);
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(GrpcServerTls) {
    Y_UNIT_TEST(SupportedGroups) {
        TPortManager portManager;
        const ui16 port = portManager.GetTcpPort();
        TSslData sslData;
        sslData.Cert = NInterconnect::GetCertificateForTest();
        sslData.Key = NInterconnect::GetPrivateKeyForTest();

        TServerOptions options;
        options.SetHost("127.0.0.1")
            .SetPort(port)
            .SetGRpcShutdownDeadline(TDuration::Seconds(5))
            .SetSslData(sslData);

        TGRpcServer server(options);
        server.Start();
        Y_DEFER { server.Stop(); };

        for (int tlsVersion : {TLS1_2_VERSION, TLS1_3_VERSION}) {
            CheckHandshake(port, tlsVersion, "P-256", 256);
            CheckHandshake(port, tlsVersion, "P-384", 384);
        }
        CheckHandshake(port, TLS1_3_VERSION, "X25519", 0);
    }
}

} // namespace NYdbGrpc
