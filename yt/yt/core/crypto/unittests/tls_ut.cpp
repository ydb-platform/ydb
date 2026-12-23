#include <yt/yt/core/test_framework/framework.h>
#include <yt/yt/core/test_framework/test_key.h>

#include <yt/yt/core/net/address.h>
#include <yt/yt/core/net/dialer.h>
#include <yt/yt/core/net/connection.h>
#include <yt/yt/core/net/listener.h>
#include <yt/yt/core/net/config.h>
#include <yt/yt/core/net/private.h>

#include <yt/yt/core/concurrency/async_stream_helpers.h>
#include <yt/yt/core/concurrency/poller.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/thread_pool_poller.h>

#include <yt/yt/core/rpc/grpc/dispatcher.h>

#include <yt/yt/core/crypto/config.h>
#include <yt/yt/core/crypto/tls.h>

#include <yt/yt/core/http/compression.h>
#include <yt/yt/core/http/config.h>
#include <yt/yt/core/http/stream.h>

#include <util/stream/input.h>

#include <util/system/env.h>

namespace NYT {
namespace {

using namespace NCrypto;
using namespace NRpc;
using namespace NNet;
using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

class TMockListener
    : public IListener
{
public:
    MOCK_METHOD(const TNetworkAddress&, GetAddress, (), (const, override));
    MOCK_METHOD(TFuture<IConnectionPtr>, Accept, (), (override));
    MOCK_METHOD(void, Shutdown, (), (override));
};

class TTlsTest
    : public ::testing::Test
{
public:
    TTlsTest()
    {
        // Piggybacking on openssl initialization in grpc.
        GrpcLock = NRpc::NGrpc::TDispatcher::Get()->GetLibraryLock();
        Context = New<TSslContext>();

        Context->AddCertificate(GetTestKeyContent("cert.pem"));
        Context->AddPrivateKey(GetTestKeyContent("key.pem"));
        Context->AddCertificateAuthority(GetTestKeyContent("ca.pem"));
        Context->Commit();

        Poller = CreateThreadPoolPoller(2, "TlsTest");
    }

    ~TTlsTest()
    {
        Poller->Shutdown();
    }

    std::pair<IConnectionPtr, IConnectionPtr> ConnectTlsPeer()
    {
        auto tcpListener = CreateListener(TNetworkAddress::CreateIPv6Loopback(/*port*/ 0), /*poller*/ Poller, /*acceptor*/ Poller);
        Dialer = Context->CreateDialer(New<TDialerConfig>(), Poller, NetLogger());
        auto peer = WaitForFast(Dialer->Dial(tcpListener->GetAddress()))
            .ValueOrThrow();
        auto transport = WaitForFast(tcpListener->Accept())
            .ValueOrThrow();
        return {std::move(peer), std::move(transport)};
    }

    IConnectionPtr AcceptTlsConnection(IConnectionPtr transport)
    {
        auto listener = New<TMockListener>();
        EXPECT_CALL(*listener, Accept()).WillOnce(testing::Return(MakeFuture(std::move(transport))));
        Listener = Context->CreateListener(listener, Poller);
        return WaitForFast(Listener->Accept())
            .ValueOrThrow();
    }

    void WriteAndCheckPayload(const IConnectionPtr& sender, const IConnectionPtr& peer, const TSharedRef& payload)
    {
        auto written = sender->Write(payload);
        std::string received(payload.Size(), '\0');
        peer->SetReadDeadline(TInstant::Now() + TDuration::Seconds(10));
        CreateSyncAdapter(peer)->LoadOrFail(received.data(), received.size());
        WaitForFast(written.WithTimeout(TDuration::Seconds(10)))
            .ThrowOnError();
        EXPECT_EQ(payload.ToStringBuf(), received);
    }

    void PingPong()
    {
        auto localhost = TNetworkAddress::CreateIPv6Loopback(0);
        Listener = Context->CreateListener(localhost, Poller, Poller);

        auto config = New<TDialerConfig>();
        config->SetDefaults();
        Dialer = Context->CreateDialer(config, Poller, NetLogger());

        auto context = New<TDialerContext>();
        context->Host = "localhost";

        auto asyncFirstSide = Dialer->Dial(Listener->GetAddress(), context);
        auto asyncSecondSide = Listener->Accept();

        auto firstSide = WaitForFast(asyncFirstSide).ValueOrThrow();
        auto secondSide = WaitForFast(asyncSecondSide).ValueOrThrow();

        auto buffer = TSharedRef::FromString(std::string("ping"));
        auto outputBuffer = TSharedMutableRef::Allocate(4);

        auto result = WaitForFast(firstSide->Write(buffer));
        ASSERT_EQ(WaitForFast(secondSide->Read(outputBuffer)).ValueOrThrow(), 4u);
        result.ThrowOnError();
        ASSERT_EQ(ToString(outputBuffer), ToString(buffer));

        WaitForFast(secondSide->Write(buffer)).ThrowOnError();
        ASSERT_EQ(WaitForFast(firstSide->Read(outputBuffer)).ValueOrThrow(), 4u);
        ASSERT_EQ(ToString(outputBuffer), ToString(buffer));

        WaitFor(firstSide->Close())
            .ThrowOnError();
        ASSERT_EQ(WaitForFast(secondSide->Read(outputBuffer)).ValueOrThrow(), 0u);
    }

    NRpc::NGrpc::TGrpcLibraryLockPtr GrpcLock;
    TSslContextPtr Context;
    IPollerPtr Poller;
    IListenerPtr Listener;
    IDialerPtr Dialer;
};

TEST_F(TTlsTest, CreateContext)
{
    // Not that trivial as it seems!
}

TEST_F(TTlsTest, CreateSslObject)
{
    auto ssl = Context->NewSsl();
}

TEST_F(TTlsTest, CreateListener)
{
    auto localhost = TNetworkAddress::CreateIPv6Loopback(0);
    auto listener = Context->CreateListener(localhost, Poller, Poller);
}

TEST_F(TTlsTest, CreateDialer)
{
    auto config = New<TDialerConfig>();
    config->SetDefaults();
    auto dialer = Context->CreateDialer(config, Poller, NetLogger());
}

TEST_F(TTlsTest, SimplePingPong)
{
    PingPong();
}

TEST_F(TTlsTest, WriteThenCloseDeliversFullPayload)
{
    Listener = Context->CreateListener(TNetworkAddress::CreateIPv6Loopback(/*port*/ 0), /*poller*/ Poller, /*acceptor*/ Poller);
    Dialer = Context->CreateDialer(New<TDialerConfig>(), Poller, NetLogger());
    auto receiver = WaitForFast(Dialer->Dial(Listener->GetAddress()))
        .ValueOrThrow();
    auto sender = WaitForFast(Listener->Accept())
        .ValueOrThrow();

    // The ciphertext spans several writes to the underlying socket.
    auto payload = TSharedRef::FromString(std::string(4_MB, 'x'));
    auto written = sender->Write(payload);
    auto closed = written.Apply(BIND(&IConnection::Close, std::move(sender)));

    receiver->SetReadDeadline(TInstant::Now() + TDuration::Seconds(10));
    std::string received(payload.Size(), '\0');
    CreateSyncAdapter(receiver)->LoadOrFail(received.data(), received.size());
    WaitForFast(closed.WithTimeout(TDuration::Seconds(10)))
        .ThrowOnError();
    EXPECT_EQ(payload.ToStringBuf(), received);
}

TEST_F(TTlsTest, WriteReturnsTransportError)
{
    auto [peer, transport] = ConnectTlsPeer();
    auto sender = AcceptTlsConnection(transport);

    // Complete the handshake before failing the transport underneath the TLS writer.
    auto ping = TSharedRef::FromString(std::string("ping"));
    WriteAndCheckPayload(sender, peer, ping);

    WaitForFast(transport->Abort())
        .ThrowOnError();
    auto error = WaitForFast(sender->Write(ping));
    EXPECT_TRUE(error.FindMatching(NNet::EErrorCode::Aborted)) << ToString(error);
}

class TMockTransport
    : public IConnection
{
public:
    MOCK_METHOD(TFuture<size_t>, Read, (const TSharedMutableRef&), (override));
    MOCK_METHOD(TFuture<void>, Write, (const TSharedRef&), (override));
    MOCK_METHOD(TFuture<void>, WriteV, (const TSharedRefArray&), (override));
    MOCK_METHOD(TFuture<void>, CloseRead, (), (override));
    MOCK_METHOD(TFuture<void>, CloseWrite, (), (override));
    MOCK_METHOD(TFuture<void>, Close, (), (override));
    MOCK_METHOD(TFuture<void>, Abort, (), (override));
    MOCK_METHOD(int, GetHandle, (), (const, override));
    MOCK_METHOD(TConnectionId, GetId, (), (const, override));
    MOCK_METHOD(const TNetworkAddress&, GetLocalAddress, (), (const, override));
    MOCK_METHOD(const TNetworkAddress&, GetRemoteAddress, (), (const, override));
    MOCK_METHOD(i64, GetReadByteCount, (), (const, override));
    MOCK_METHOD(i64, GetWriteByteCount, (), (const, override));
    MOCK_METHOD(TConnectionStatistics, GetReadStatistics, (), (const, override));
    MOCK_METHOD(TConnectionStatistics, GetWriteStatistics, (), (const, override));
    MOCK_METHOD(void, SetReadDeadline, (std::optional<TInstant>), (override));
    MOCK_METHOD(void, SetWriteDeadline, (std::optional<TInstant>), (override));
    MOCK_METHOD(bool, IsIdle, (), (const, override));
    MOCK_METHOD(bool, IsReusable, (), (const, override));
    MOCK_METHOD(bool, SetNoDelay, (), (override));
    MOCK_METHOD(bool, SetKeepAlive, (), (override));
    MOCK_METHOD(void, SubscribePeerDisconnect, (TCallback<void()>), (override));
};

TEST_F(TTlsTest, WriteWaitsForFinalTransportResult)
{
    auto [peer, socket] = ConnectTlsPeer();
    auto transport = New<TMockTransport>();
    auto payloadStarted = NewPromise<void>();
    auto firstPayloadWrite = NewPromise<void>();
    auto tailResult = NewPromise<void>();
    EXPECT_CALL(*transport, Read).WillRepeatedly(testing::Invoke(socket.Get(), &IConnection::Read));
    EXPECT_CALL(*transport, Write)
        .WillRepeatedly([socket, payloadStarted, firstPayloadWrite, tailResult] (const TSharedRef& chunk) {
            bool isTail = payloadStarted.IsSet() && !firstPayloadWrite.TrySet();
            auto written = socket->Write(chunk);
            if (isTail) {
                return written.Apply(BIND([tailResult] {
                    return tailResult.ToFuture();
                }));
            }
            return written;
        });
    auto sender = AcceptTlsConnection(transport);

    auto ping = TSharedRef::FromString(std::string("ping"));
    WriteAndCheckPayload(sender, peer, ping);

    // The payload is one byte larger than TlsBufferSize, so the second transport
    // write carries the tail. Keep its result pending after the peer receives it.
    auto payload = TSharedRef::FromString(std::string(1_MB + 1, 'x'));
    payloadStarted.Set();
    auto written = sender->Write(payload);
    std::string received(payload.Size(), '\0');
    peer->SetReadDeadline(TInstant::Now() + TDuration::Seconds(10));
    CreateSyncAdapter(peer)->LoadOrFail(received.data(), received.size());
    ASSERT_EQ(payload.ToStringBuf(), received);
    EXPECT_FALSE(written.IsSet());

    TError error(NNet::EErrorCode::Aborted, "Last transport write failed");
    tailResult.Set(error);
    EXPECT_EQ(error, WaitForFast(written.WithTimeout(TDuration::Seconds(10))));
}

TEST_F(TTlsTest, FailedCompressedWriteReleasesConnection)
{
    Listener = Context->CreateListener(TNetworkAddress::CreateIPv6Loopback(/*port*/ 0), /*poller*/ Poller, /*acceptor*/ Poller);
    Dialer = CreateDialer(New<TDialerConfig>(), Poller, NetLogger());
    auto client = WaitForFast(Dialer->Dial(Listener->GetAddress()))
        .ValueOrThrow();
    auto connection = WaitForFast(Listener->Accept())
        .ValueOrThrow();
    auto weakConnection = MakeWeak(connection);

    WaitForFast(connection->Abort())
        .ThrowOnError();

    auto response = New<NHttp::THttpOutput>(
        connection,
        NHttp::EMessageType::Response,
        New<NHttp::THttpIOConfig>());
    auto compressor = NHttp::CreateCompressingAdapter(response, "gzip", Poller->GetInvoker());
    auto weakCompressor = MakeWeak(compressor);

    // Finishing even an empty gzip response writes its header and trailer.
    // The compressed buffer's holder owns the compressor, which owns the
    // response and connection. Failed writes must release that buffer.
    EXPECT_FALSE(WaitForFast(compressor->Close()).IsOK());

    compressor.Reset();
    response.Reset();
    connection.Reset();

    WaitForPredicate(
        [&] {
            return weakCompressor.IsExpired() && weakConnection.IsExpired();
        },
        TWaitForPredicateOptions{
            .IterationCount = 100,
            .Period = TDuration::MilliSeconds(10),
        });
}

TEST_F(TTlsTest, LoadCertificatesFromValues)
{
    auto config = New<TSslContextConfig>();
    config->CertificateAuthority = CreateTestKeyBlob("ca.pem");
    config->CertificateChain = CreateTestKeyBlob("cert.pem");
    config->PrivateKey = CreateTestKeyBlob("key.pem");
    Context->Reset();
    Context->ApplyConfig(config);
    Context->Commit();
    PingPong();
}

TEST_F(TTlsTest, LoadCertificatesFromFiles)
{
    auto config = New<TSslContextConfig>();
    config->CertificateAuthority = CreateTestKeyFile("ca.pem");
    config->CertificateChain = CreateTestKeyFile("cert.pem");
    config->PrivateKey = CreateTestKeyFile("key.pem");
    Context->Reset();
    Context->ApplyConfig(config);
    Context->Commit();
    PingPong();
}

TEST_F(TTlsTest, LoadBuiltInCertificateAuthorityForEmptyConfig)
{
    UnsetEnv("SSL_CERT_FILE");
    Context->Reset();
    Context->ApplyConfig(nullptr);
    Context->AddCertificate(GetTestKeyContent("cert.pem"));
    Context->AddPrivateKey(GetTestKeyContent("key.pem"));
    Context->Commit();
    EXPECT_THROW_WITH_SUBSTRING(PingPong(), "SSL_do_handshake failed");
}

TEST_F(TTlsTest, LoadBuiltInCertificateAuthorityAsDefault)
{
    UnsetEnv("SSL_CERT_FILE");
    auto config = New<TSslContextConfig>();
    config->CertificateChain = CreateTestKeyFile("cert.pem");
    config->PrivateKey = CreateTestKeyFile("key.pem");
    Context->Reset();
    Context->ApplyConfig(config);
    Context->Commit();
    EXPECT_THROW_WITH_SUBSTRING(PingPong(), "SSL_do_handshake failed");
}

TEST_F(TTlsTest, LoadEnvironmentCertificateAuthorityForEmptyConfig)
{
    auto ca = CreateTestKeyFile("ca.pem");
    SetEnv("SSL_CERT_FILE", TString(*ca->FileName));
    Context->Reset();
    Context->ApplyConfig(nullptr);
    Context->AddCertificate(GetTestKeyContent("cert.pem"));
    Context->AddPrivateKey(GetTestKeyContent("key.pem"));
    Context->Commit();
    PingPong();
    UnsetEnv("SSL_CERT_FILE");
}

TEST_F(TTlsTest, LoadEnvironmentCertificateAuthorityAsDefault)
{
    auto ca = CreateTestKeyFile("ca.pem");
    SetEnv("SSL_CERT_FILE", TString(*ca->FileName));
    auto config = New<TSslContextConfig>();
    config->CertificateChain = CreateTestKeyFile("cert.pem");
    config->PrivateKey = CreateTestKeyFile("key.pem");
    Context->Reset();
    Context->ApplyConfig(config);
    Context->Commit();
    PingPong();
    UnsetEnv("SSL_CERT_FILE");
}

TEST(TTlsTestWithoutFixtureTest, LoadCertificateChain)
{
    auto grpcLock = NRpc::NGrpc::TDispatcher::Get()->GetLibraryLock();
    auto context = New<TSslContext>();
    auto certificateChain = GetTestKeyContent("ca.pem") + GetTestKeyContent("cert.pem");
    context->AddCertificateChain(certificateChain);
    context->Commit();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT
