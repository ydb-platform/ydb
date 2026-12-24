#include <ydb/library/actors/interconnect/interconnect_common.h>
#include <ydb/library/actors/interconnect/interconnect_stream.h>
#include <ydb/library/actors/interconnect/ut/lib/tls/tls.h>

#include <library/cpp/testing/unittest/registar.h>

#include <openssl/err.h>

#include <util/generic/scope.h>
#include <util/network/pair.h>
#include <util/network/socket.h>
#include <util/stream/file.h>
#include <util/system/tempfile.h>

namespace NInterconnect {

Y_UNIT_TEST_SUITE(InterconnectSecureSocket) {
    Y_UNIT_TEST(CertificateChainEndsWithEmptyErrorQueue) {
        auto common = MakeIntrusive<NActors::TInterconnectProxyCommon>();
        common->Settings.Certificate = GetCertificateForTest();
        ERR_clear_error();
        Y_DEFER { ERR_clear_error(); };
        TSecureSocketContext context(common);
        UNIT_ASSERT_VALUES_EQUAL(ERR_peek_error(), 0);
    }

    void LeaveUnrelatedError() {
        ERR_put_error(ERR_LIB_USER, 0, ERR_R_INTERNAL_ERROR, __FILE__, __LINE__);
    }

    auto MakeSecureSockets(bool trustCa) {
        const TTempFile ca(GetTempCaPathForTest());
        auto common = MakeIntrusive<NActors::TInterconnectProxyCommon>();
        common->Settings.Certificate = GetCertificateForTest() + "\n" + TFileInput(ca.Name()).ReadAll();
        common->Settings.PrivateKey = GetPrivateKeyForTest();
        if (trustCa) {
            common->Settings.CaFilePath = ca.Name();
        }
        auto context = std::make_shared<TSecureSocketContext>(common);

        SOCKET fds[2];
        UNIT_ASSERT_VALUES_EQUAL(SocketPair(fds), 0);
        TStreamSocket clientSocket(fds[0]), serverSocket(fds[1]);
        SetNonBlock(clientSocket);
        SetNonBlock(serverSocket);
        return std::pair{MakeIntrusive<TSecureSocket>(clientSocket, context),
                         MakeIntrusive<TSecureSocket>(serverSocket, context)};
    }

    TString Establish(TSecureSocket& client, TSecureSocket& server, bool authOnly) {
        using EStatus = TSecureSocket::EStatus;
        TString err;
        bool clientReady = false, serverReady = false;
        for (int i = 0; i < 16; ++i) {
            for (bool isServer : {false, true}) {
                bool& ready = isServer ? serverReady : clientReady;
                if (ready) {
                    continue;
                }
                auto& socket = isServer ? server : client;
                LeaveUnrelatedError();
                const auto status = socket.Establish(isServer, authOnly, err);
                if (status == EStatus::ERROR) {
                    UNIT_ASSERT(err);
                    return err;
                }
                ready = status == EStatus::SUCCESS;
            }
            if (clientReady && serverReady) {
                return {};
            }
        }
        UNIT_FAIL("TLS handshake did not finish");
        return {};
    }

    Y_UNIT_TEST(StaleErrorDuringHandshakeAndRead) {
        Y_DEFER { ERR_clear_error(); };
        auto [client, server] = MakeSecureSockets(true);
        TString err = Establish(*client, *server, false);
        UNIT_ASSERT_C(!err, err);
        UNIT_ASSERT_VALUES_EQUAL(server->GetPeerCommonName(), "localhost");
        UNIT_ASSERT_STRING_CONTAINS(server->GetSignatureAlgorithm(), "pk: rsaEncryption");

        char byte;
        LeaveUnrelatedError();
        UNIT_ASSERT_VALUES_EQUAL_C(server->Recv(&byte, 1, &err), -EAGAIN, err);
        UNIT_ASSERT(server->WantRead());
        LeaveUnrelatedError();
        UNIT_ASSERT_VALUES_EQUAL_C(client->Send("x", 1, &err), 1, err);
        UNIT_ASSERT_VALUES_EQUAL(ERR_peek_error(), 0);
        UNIT_ASSERT_VALUES_EQUAL_C(server->Recv(&byte, 1, &err), 1, err);
        UNIT_ASSERT_VALUES_EQUAL(byte, 'x');
    }

    Y_UNIT_TEST(StaleErrorDuringAuthOnlyHandshake) {
        Y_DEFER { ERR_clear_error(); };
        auto [client, server] = MakeSecureSockets(true);
        const TString err = Establish(*client, *server, true);
        UNIT_ASSERT_C(!err, err);
    }

    Y_UNIT_TEST(UntrustedCertificateKeepsVerificationError) {
        Y_DEFER { ERR_clear_error(); };
        auto [client, server] = MakeSecureSockets(false);
        const TString err = Establish(*client, *server, false);
        UNIT_ASSERT_STRING_CONTAINS(err, "Error during certificate validation");
        UNIT_ASSERT_STRING_CONTAINS(err, "depth# ");
        UNIT_ASSERT_STRING_CONTAINS(err, "cert# ");
        UNIT_ASSERT_STRING_CONTAINS(err, "CN=localhost");

        // The client rejected the server certificate. The server sees the TLS alert.
        TString alert;
        UNIT_ASSERT_C(server->Establish(true, false, alert) == TSecureSocket::EStatus::ERROR, alert);
        UNIT_ASSERT_STRING_CONTAINS(alert, "alert");
        UNIT_ASSERT_VALUES_EQUAL(ERR_peek_error(), 0);
    }
}

} // namespace NInterconnect
