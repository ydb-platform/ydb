#include "http.h"
#include "http_proxy.h"

#include <ydb/core/security/certificate_check/test_utils/test_cert_auth_utils.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/executor_pool_basic.h>
#include <ydb/library/actors/core/scheduler_basic.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/actors/http/ut/tls_client_connection.h>
#include <library/cpp/monlib/consumers/collecting_consumer.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <library/cpp/resource/resource.h>
#include <util/system/tempfile.h>
#include <util/system/condvar.h>
#include <util/network/address.h>
#include <util/network/sock.h>
#include <util/random/fast.h>
#include <netinet/in.h>
#include <thread>
#include <atomic>
#include <vector>
#include <exception>
#include <functional>

enum EService : NActors::NLog::EComponent {
    MIN,
    Logger,
    MVP,
    MAX
};

namespace {

template <class TEvent>
TEvent* GrabHttpReply(NActors::TTestActorRuntimeBase& runtime, const NActors::TActorId& caller,
                    TAutoPtr<NActors::IEventHandle>& handle) {
    runtime.GrabEdgeEvents<NHttp::TEvHttpProxy::TEvHttpIncomingResponse,
        NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse,
        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle, TDuration::Seconds(10));
    UNIT_ASSERT_C(handle, "Missing HTTP reply");
    UNIT_ASSERT_VALUES_EQUAL(handle->GetRecipientRewrite(), caller);
    UNIT_ASSERT_VALUES_EQUAL(handle->GetTypeRewrite(), TEvent::EventType);
    return handle->Get<TEvent>();
}

template <typename HttpType>
void EatWholeString(TIntrusivePtr<HttpType>& request, const TString& data) {
    request->EnsureEnoughSpaceAvailable(data.size());
    auto size = std::min(request->Avail(), data.size());
    memcpy(request->Pos(), data.data(), size);
    request->Advance(size);
}

template <typename HttpType>
void EatPartialString(TIntrusivePtr<HttpType>& request, const TString& data) {
    for (char c : data) {
        request->EnsureEnoughSpaceAvailable(1);
        memcpy(request->Pos(), &c, 1);
        request->Advance(1);
    }
}

std::pair<TString, ui16> BoundHostAndPort(const TIntrusivePtr<NHttp::TSocketDescriptor>& socket) {
    sockaddr_storage ss{};
    socklen_t slen = sizeof(ss);
    Y_ABORT_UNLESS(getsockname(socket->GetDescriptor(), reinterpret_cast<sockaddr*>(&ss), &slen) == 0);
    if (ss.ss_family == AF_INET6) {
        return {"::1", ntohs(reinterpret_cast<sockaddr_in6*>(&ss)->sin6_port)};
    }
    return {"127.0.0.1", ntohs(reinterpret_cast<sockaddr_in*>(&ss)->sin_port)};
}

void AssertCanConnect(const TString& host, ui16 port) {
    TNetworkAddress addr(host, port);
    TSocket sock(addr);
    UNIT_ASSERT(static_cast<SOCKET>(sock) != INVALID_SOCKET);
}

class TParserCheckActor : public NActors::TActorBootstrapped<TParserCheckActor> {
public:
    TParserCheckActor(NActors::TActorId owner, std::function<void()> check, std::exception_ptr& error)
        : Owner(owner)
        , Check(std::move(check))
        , Error(error)
    {}

    void Bootstrap() {
        try {
            Check();
        } catch (...) {
            Error = std::current_exception();
        }
        Send(Owner, NActors::NewEvent<NActors::TEvents::TEvWakeup>());
        PassAway();
    }

private:
    const NActors::TActorId Owner;
    const std::function<void()> Check;
    std::exception_ptr& Error;
};

void CheckParserInActorContext(std::function<void()> check) {
    std::exception_ptr error;
    NActors::TTestActorRuntimeBase runtime(1, true);
    runtime.Initialize();
    const auto owner = runtime.AllocateEdgeActor();
    runtime.Register(new TParserCheckActor(owner, std::move(check), error));
    TAutoPtr<NActors::IEventHandle> handle;
    runtime.GrabEdgeEvent<NActors::TEvents::TEvWakeup>(handle);
    if (error) {
        std::rethrow_exception(error);
    }
}

struct TStreamingReparseData {
    TString First = TString(100, 'a');
    TString Large;
    TString Last = "last bytes after the large chunk";
    TString Encoding;
    TString Headers;
    TString FirstFrame;
    TString LargeFrame;
    TString LastFrame;
    size_t LengthLineSize;
    size_t LargeCompressedSize;

    explicit TStreamingReparseData(TStringBuf encoding)
        : Encoding(encoding)
    {
        TFastRng64 rng(26996);
        // Poorly compressible payload: the compressed chunk stays several times larger than the
        // 64K socket buffer while keeping the suite inside its SMALL time budget under sanitizers.
        Large.resize(256 * 1024);
        for (char& ch : Large) {
            ch = static_cast<char>(rng.GenRand());
        }
        NHttp::TCompressContext compressor;
        if (Encoding) {
            compressor.InitCompress(Encoding);
            UNIT_ASSERT(compressor);
        }
        const TString first = Encoding ? compressor.Compress(First, false) : First;
        const TString large = Encoding ? compressor.Compress(Large, false) : Large;
        const TString last = Encoding ? compressor.Compress(Last, true) : Last;
        LargeCompressedSize = large.size();
        UNIT_ASSERT(LargeCompressedSize > NHttp::THttpConfig::BUFFER_SIZE);
        auto frame = [](const TString& bytes) {
            return NHttp::ToHex(bytes.size()) + "\r\n" + bytes + "\r\n";
        };
        FirstFrame = frame(first);
        LargeFrame = frame(large);
        LastFrame = frame(last);
        LengthLineSize = NHttp::ToHex(large.size()).size() + 2;
        Headers = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n";
        if (Encoding) {
            Headers += "Content-Encoding: " + Encoding + "\r\n";
        }
        Headers += "Transfer-Encoding: chunked\r\n\r\n";
    }

    TString Expected() const {
        return First + Large + Last;
    }
};

// Move the parser to fresh storage the way a growing socket buffer would, but deterministically:
// the copy is made while the old block is alive, and the old block is freed before Reparse() runs.
void RelocateParserStorage(NHttp::TSocketBuffer& buffer) {
    TBuffer replacement;
    replacement.Reserve(buffer.Capacity());
    replacement.Append(buffer.Data(), buffer.Size());
    UNIT_ASSERT(replacement.Data() != buffer.Data());
    UNIT_ASSERT(replacement.Capacity() >= buffer.Capacity());
    static_cast<TBuffer&>(buffer).Swap(replacement);
}

struct TStreamingReparseDriver {
    NHttp::THttpResponseParser Parser;
    TString Received;
    size_t Chunks = 0;

    explicit TStreamingReparseDriver(const TStreamingReparseData& data) {
        // Allocate before parsing so only the explicit Swap can relocate storage.
        Parser.Reserve(data.Headers.size() + data.FirstFrame.size() + data.LargeFrame.size()
            + data.LastFrame.size() + NHttp::TSocketBuffer::BUFFER_MIN_STEP);
    }

    void Extract(bool truncate) {
        Received += Parser.ExtractDataChunk();
        ++Chunks;
        if (truncate) {
            Parser.TruncateToHeaders();
        }
    }

    void Feed(TStringBuf bytes, bool extract = true) {
        UNIT_ASSERT(bytes.size() <= Parser.Avail());
        memcpy(Parser.Pos(), bytes.data(), bytes.size());
        size_t remaining = bytes.size();
        while (remaining) {
            remaining -= Parser.AdvancePartial(remaining);
            if (!Parser.Streaming && Parser.HasCompletedHeaders()) {
                Parser.SwitchToStreaming();
            }
            if (extract && Parser.HasNewStreamingDataChunk()) {
                Extract(remaining == 0);
            }
        }
    }

    void Relocate(bool checkState = true) {
        const auto stage = Parser.Stage;
        const auto lastStage = Parser.LastSuccessStage;
        const size_t size = Parser.Size();
        const size_t lineSize = Parser.Line.size();
        const TString body(Parser.Body);
        const TString headers(Parser.Headers);
        RelocateParserStorage(Parser);
        Parser.Reparse();
        if (checkState) {
            UNIT_ASSERT_VALUES_EQUAL(Parser.Size(), size);
            UNIT_ASSERT(Parser.Pos() == Parser.Data() + size);
            UNIT_ASSERT_VALUES_EQUAL(Parser.Avail(), Parser.Capacity() - size);
            UNIT_ASSERT(Parser.Stage == stage);
            UNIT_ASSERT(Parser.LastSuccessStage == lastStage);
            UNIT_ASSERT_VALUES_EQUAL(Parser.Line.size(), lineSize);
            UNIT_ASSERT(Parser.Line.empty() || Parser.Line.end() == Parser.Pos());
            UNIT_ASSERT_VALUES_EQUAL(Parser.Body, body);
            UNIT_ASSERT_VALUES_EQUAL(Parser.Headers, headers);
        }
    }

    void CheckComplete(const TStreamingReparseData& data) const {
        UNIT_ASSERT(Parser.IsReady());
        UNIT_ASSERT(!Parser.IsError());
        UNIT_ASSERT_VALUES_EQUAL(Parser.ContentEncoding, data.Encoding);
        UNIT_ASSERT_VALUES_EQUAL(Chunks, 3);
        const TString expected = data.Expected();
        UNIT_ASSERT_VALUES_EQUAL(Received.size(), expected.size());
        UNIT_ASSERT_C(Received == expected, "stream body bytes differ");
    }
};

enum class EStreamingReparseCase {
    EmptyLength,
    LengthCR,
    PartialData,
    DataCR,
    RepeatedMove,
    RetainedPrefix,
    PendingBody,
    FinalCR,
    InvalidHeader,
};

TStringBuf StreamingReparseCaseName(EStreamingReparseCase scenario) {
    static constexpr TStringBuf Names[] = {
        "EmptyLength", "LengthCR", "PartialData", "DataCR", "RepeatedMove",
        "RetainedPrefix", "PendingBody", "FinalCR", "InvalidHeader",
    };
    return Names[static_cast<size_t>(scenario)];
}

// Where the large frame is cut before relocation, and how much is fed between two relocations.
// Both only need to land inside the chunk data, away from any boundary.
constexpr size_t MidChunkCut = 32768;
constexpr size_t BetweenRelocations = 17;

void RunStreamingReparse(const TStreamingReparseData& data, EStreamingReparseCase scenario) {
    TStreamingReparseDriver driver(data);
    if (scenario == EStreamingReparseCase::RetainedPrefix) {
        driver.Feed(data.Headers + data.FirstFrame + data.LargeFrame.substr(0, 1));
        UNIT_ASSERT_VALUES_EQUAL(driver.Chunks, 1);
        UNIT_ASSERT(driver.Parser.Size() > data.Headers.size());
        driver.Relocate();
        UNIT_ASSERT(!driver.Parser.HasNewStreamingDataChunk());
        driver.Feed(data.LargeFrame.substr(1, 1));
        driver.Feed(data.LargeFrame.substr(2));
    } else if (scenario == EStreamingReparseCase::PendingBody) {
        driver.Feed(data.Headers + data.FirstFrame, false);
        UNIT_ASSERT(driver.Parser.HasNewStreamingDataChunk());
        driver.Relocate();
        driver.Extract(true);
        driver.Feed(data.LargeFrame);
    } else {
        driver.Feed(data.Headers + data.FirstFrame);
        UNIT_ASSERT_VALUES_EQUAL(driver.Chunks, 1);
        UNIT_ASSERT_VALUES_EQUAL(driver.Parser.Size(), data.Headers.size());
        size_t cut = data.LengthLineSize + MidChunkCut;
        switch (scenario) {
            case EStreamingReparseCase::EmptyLength: cut = 0; break;
            case EStreamingReparseCase::LengthCR: cut = data.LengthLineSize - 1; break;
            case EStreamingReparseCase::DataCR:
                cut = data.LengthLineSize + data.LargeCompressedSize + 1;
                break;
            default: break;
        }
        driver.Feed(data.LargeFrame.substr(0, cut));
        if (scenario == EStreamingReparseCase::InvalidHeader) {
            const size_t colon = data.Headers.find("Content-Type:");
            UNIT_ASSERT(colon != TString::npos);
            driver.Parser.Data()[colon + TStringBuf("Content-Type").size()] = ' ';
            driver.Relocate(false);
            UNIT_ASSERT(driver.Parser.IsError());
            UNIT_ASSERT_VALUES_EQUAL(driver.Parser.GetErrorText(), "Invalid http header");
            return;
        }
        driver.Relocate();
        if (scenario == EStreamingReparseCase::RepeatedMove) {
            driver.Feed(data.LargeFrame.substr(cut, BetweenRelocations));
            cut += BetweenRelocations;
            driver.Relocate();
        }
        driver.Feed(data.LargeFrame.substr(cut));
    }
    driver.Feed(data.LastFrame);
    if (scenario == EStreamingReparseCase::FinalCR) {
        driver.Feed("0\r\n\r");
        driver.Relocate();
        driver.Feed("\n");
    } else {
        driver.Feed("0\r\n\r\n");
    }
    driver.CheckComplete(data);
}

// One actor runtime and one payload per group. Creating them per scenario dominated the suite
// time under the thread sanitizer, where thread setup is far more expensive than the parsing.
void CheckStreamingReparse(TStringBuf encoding, std::vector<EStreamingReparseCase> scenarios) {
    CheckParserInActorContext([encoding = TString(encoding), scenarios = std::move(scenarios)] {
        const TStreamingReparseData data(encoding);
        for (EStreamingReparseCase scenario : scenarios) {
            // Named on stderr so a failing scenario is identifiable inside a grouped test.
            Cerr << "K26996 " << (data.Encoding ? data.Encoding.c_str() : "identity")
                 << " scenario: " << StreamingReparseCaseName(scenario) << Endl;
            RunStreamingReparse(data, scenario);
        }
    });
}

void CheckStreamingReparseTcp(TStringBuf encoding) {
    const TStreamingReparseData data(encoding);
    NActors::TTestActorRuntimeBase runtime(1, true);
    runtime.Initialize();
    TPortManager ports;
    const auto port = ports.GetTcpPort();
    const auto proxyId = runtime.Register(NHttp::CreateHttpProxy());
    const auto serverId = runtime.AllocateEdgeActor();
    const auto clientId = runtime.AllocateEdgeActor();
    TAutoPtr<NActors::IEventHandle> handle;
    auto* listen = NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port);
    // Without this the server side strips Content-Encoding and streams identity data.
    listen->CompressContentTypes = {"text/plain"};
    runtime.Send(NActors::IEventHandle::Create(proxyId, serverId, listen), 0, true);
    runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);
    runtime.Send(NActors::IEventHandle::Create(proxyId, serverId,
        NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/k26996", serverId)), 0, true);
    auto request = NHttp::THttpOutgoingRequest::CreateHttpRequest(
        "GET", "127.0.0.1:" + ToString(port), "/k26996");
    request->Set("Accept-Encoding", encoding);
    auto event = NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(request);
    event->StreamContentTypes = {"text/plain"};
    runtime.Send(NActors::IEventHandle::Create(proxyId, clientId, event), 0, true);
    auto* incoming = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);
    const auto connectionId = handle->Sender;
    auto response = incoming->Request->CreateResponseString(data.Headers);
    UNIT_ASSERT_C(response->CompressContext, "server must compress the streamed response");
    runtime.Send(NActors::IEventHandle::Create(connectionId, serverId,
        NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(response)), 0, true);
    auto sendChunk = [&](const TString& body) {
        runtime.Send(NActors::IEventHandle::Create(connectionId, serverId,
            NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(response->CreateDataChunk(body))), 0, true);
    };
    sendChunk(data.First);
    auto* headers = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse>(handle);
    UNIT_ASSERT_VALUES_EQUAL(headers->Response->Status, "200");
    UNIT_ASSERT_VALUES_EQUAL(headers->Response->ContentEncoding, encoding);
    UNIT_ASSERT(headers->Response->IsChunkedEncoding());
    auto* first = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);
    UNIT_ASSERT(!first->Error);
    UNIT_ASSERT(!first->IsEndOfData());
    UNIT_ASSERT_VALUES_EQUAL(first->Data, data.First);
    TString received = first->Data;
    // Delivery of the first chunk is the barrier before sending the large chunk.
    sendChunk(data.Large);
    sendChunk(data.Last);
    runtime.Send(NActors::IEventHandle::Create(connectionId, serverId,
        NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(response->CreateDataChunk())), 0, true);
    for (;;) {
        auto* chunk = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);
        UNIT_ASSERT_C(!chunk->Error, chunk->Error);
        received += chunk->Data;
        if (chunk->IsEndOfData()) {
            break;
        }
    }
    const TString expected = data.Expected();
    UNIT_ASSERT_VALUES_EQUAL(received.size(), expected.size());
    UNIT_ASSERT_C(received == expected, "TCP stream body bytes differ");
}

}

Y_UNIT_TEST_SUITE(HttpProxy) {
    Y_UNIT_TEST(K26996DeflateScenarios) {
        CheckStreamingReparse("deflate", {
            EStreamingReparseCase::EmptyLength,
            EStreamingReparseCase::LengthCR,
            EStreamingReparseCase::PartialData,
            EStreamingReparseCase::DataCR,
            EStreamingReparseCase::RepeatedMove,
            EStreamingReparseCase::RetainedPrefix,
            EStreamingReparseCase::PendingBody,
            EStreamingReparseCase::FinalCR,
            EStreamingReparseCase::InvalidHeader,
        });
    }

    Y_UNIT_TEST(K26996IdentityScenarios) {
        CheckStreamingReparse("", {
            EStreamingReparseCase::PartialData,
            EStreamingReparseCase::RetainedPrefix,
            EStreamingReparseCase::PendingBody,
        });
    }

    Y_UNIT_TEST(K26996DeflateTcp) {
        CheckStreamingReparseTcp("deflate");
    }

    Y_UNIT_TEST(K26996GzipTcp) {
        CheckStreamingReparseTcp("gzip");
    }

    Y_UNIT_TEST(BasicParsing) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "GET /test HTTP/1.1\r\nHost: test\r\nSome-Header: 32344\r\n\r\n");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Done);
        UNIT_ASSERT_EQUAL(request->Method, "GET");
        UNIT_ASSERT_EQUAL(request->URL, "/test");
        UNIT_ASSERT_EQUAL(request->Protocol, "HTTP");
        UNIT_ASSERT_EQUAL(request->Version, "1.1");
        UNIT_ASSERT_EQUAL(request->Host, "test");
        UNIT_ASSERT_EQUAL(request->Headers, "Host: test\r\nSome-Header: 32344\r\n\r\n");
    }

    Y_UNIT_TEST(HeaderParsingError_Request) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "GET /test HTTP/1.1\r\nHost: test\r\nHeader-Without-A-Colon\r\n\r\n");
        UNIT_ASSERT_C(request->IsError(), static_cast<int>(request->Stage));
        UNIT_ASSERT_EQUAL_C(request->GetErrorText(), "Invalid http header", static_cast<int>(request->LastSuccessStage));
    }

    Y_UNIT_TEST(HeaderParsingError_Response) {
        NHttp::THttpIncomingResponsePtr response = new NHttp::THttpIncomingResponse(nullptr);
        EatPartialString(response, "HTTP/1.1 200 OK\r\nConnection: close\r\nHeader-Without-A-Colon\r\n\r\n");
        UNIT_ASSERT_C(response->IsError(), static_cast<int>(response->Stage));
        UNIT_ASSERT_EQUAL_C(response->GetErrorText(), "Invalid http header", static_cast<int>(response->LastSuccessStage));
    }

    Y_UNIT_TEST(GetWithSpecifiedContentType) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "GET /test HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nSome-Header: 32344\r\n\r\n");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Done);
        UNIT_ASSERT_EQUAL(request->Method, "GET");
        UNIT_ASSERT_EQUAL(request->URL, "/test");
        UNIT_ASSERT_EQUAL(request->Protocol, "HTTP");
        UNIT_ASSERT_EQUAL(request->Version, "1.1");
        UNIT_ASSERT_EQUAL(request->Host, "test");
        UNIT_ASSERT_EQUAL(request->Headers, "Host: test\r\nContent-Type: application/json\r\nSome-Header: 32344\r\n\r\n");
    }

    Y_UNIT_TEST(BasicParsingChunkedBodyRequest) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "POST /Url HTTP/1.1\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nthis\r\n4\r\n is \r\n5\r\ntest.\r\n0\r\n\r\n");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Done);
        UNIT_ASSERT_EQUAL(request->Method, "POST");
        UNIT_ASSERT_EQUAL(request->URL, "/Url");
        UNIT_ASSERT_EQUAL(request->Connection, "close");
        UNIT_ASSERT_EQUAL(request->Protocol, "HTTP");
        UNIT_ASSERT_EQUAL(request->Version, "1.1");
        UNIT_ASSERT_EQUAL(request->TransferEncoding, "chunked");
        UNIT_ASSERT_EQUAL(request->Body, "this is test.");
    }

    Y_UNIT_TEST(BasicParsingChunkedBigBodyRequest) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        TString bigChunk = TString(NHttp::THttpConfig::BUFFER_MIN_STEP, 'a');
        TString testBody;
        EatPartialString(request, "POST /Url HTTP/1.1\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n");
        for (size_t size = 0; size < NHttp::THttpConfig::BUFFER_SIZE; size += bigChunk.size()) {
            EatPartialString(request, (std::ostringstream() << std::hex << bigChunk.size() << "\r\n").str());
            EatPartialString(request, bigChunk);
            EatPartialString(request, "\r\n");
            testBody += bigChunk;
        }
        EatPartialString(request, "0\r\n\r\n");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Done);
        UNIT_ASSERT_EQUAL(request->Method, "POST");
        UNIT_ASSERT_EQUAL(request->URL, "/Url");
        UNIT_ASSERT_EQUAL(request->Connection, "close");
        UNIT_ASSERT_EQUAL(request->Protocol, "HTTP");
        UNIT_ASSERT_EQUAL(request->Version, "1.1");
        UNIT_ASSERT_EQUAL(request->TransferEncoding, "chunked");
        UNIT_ASSERT_EQUAL(request->Body, testBody);
    }

    Y_UNIT_TEST(BasicParsingBigHeadersRequest) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "POST /Url HTTP/1.1\r\nConnection: close\r\n");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Header);
        TString bigChunk = TString(NHttp::THttpIncomingRequest::MaxHeaderSize * 2, 'a');
        EatPartialString(request, bigChunk);
        UNIT_ASSERT_VALUES_EQUAL(int(request->Stage), int(NHttp::THttpIncomingRequest::EParseStage::Error));
        UNIT_ASSERT_EQUAL(request->LastSuccessStage, NHttp::THttpIncomingRequest::EParseStage::Header);
    }

    Y_UNIT_TEST(BrokenParsingMethod) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "POSTPOSTPOSTPOSTPOSTPOSTPOST /Url HTTP/1.1\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n12345678901234567890\r\n");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Error);
        UNIT_ASSERT_EQUAL(request->LastSuccessStage, NHttp::THttpIncomingRequest::EParseStage::Method);
    }

    Y_UNIT_TEST(BrokenParsingChunkedBodyRequest) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "POST /Url HTTP/1.1\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n12345678901234567890\r\n");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Error);
        UNIT_ASSERT_EQUAL(request->LastSuccessStage, NHttp::THttpIncomingRequest::EParseStage::ChunkLength);
    }

    Y_UNIT_TEST(BinaryDataInMethod) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        TString binaryMethod = "G\x01T";
        EatPartialString(request, binaryMethod + " /test HTTP/1.1\r\nHost: test\r\n\r\n");
        UNIT_ASSERT_C(request->IsError(), static_cast<int>(request->Stage));
        UNIT_ASSERT_EQUAL(request->GetErrorText(), "Invalid http method");
    }

    Y_UNIT_TEST(BinaryDataInURL) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        TString binaryUrl = "/test\x80path";
        EatPartialString(request, "GET " + binaryUrl + " HTTP/1.1\r\nHost: test\r\n\r\n");
        UNIT_ASSERT_C(request->IsError(), static_cast<int>(request->Stage));
        UNIT_ASSERT_EQUAL(request->GetErrorText(), "Invalid url");
    }

    Y_UNIT_TEST(BinaryDataInProtocol) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "GET /test HT\x01P/1.1\r\nHost: test\r\n\r\n");
        UNIT_ASSERT_C(request->IsError(), static_cast<int>(request->Stage));
        UNIT_ASSERT_EQUAL(request->GetErrorText(), "Invalid http protocol");
    }

    Y_UNIT_TEST(BinaryDataInVersion) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "GET /test HTTP/1\x02" "\x03" "1\r\nHost: test\r\n\r\n");
        UNIT_ASSERT_C(request->IsError(), static_cast<int>(request->Stage));
        UNIT_ASSERT_EQUAL(request->GetErrorText(), "Invalid http version");
    }

    Y_UNIT_TEST(BinaryDataInHeader) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        TString binaryHeader = "X-Bad\x01Header: value";
        EatPartialString(request, "GET /test HTTP/1.1\r\n" + binaryHeader + "\r\n\r\n");
        UNIT_ASSERT_C(request->IsError(), static_cast<int>(request->Stage));
        UNIT_ASSERT_EQUAL(request->GetErrorText(), "Invalid http header");
    }

    Y_UNIT_TEST(BinaryDataInHeaderValue) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        TString binaryHeader = "X-Header: val\x80ue";
        EatPartialString(request, "GET /test HTTP/1.1\r\n" + binaryHeader + "\r\n\r\n");
        UNIT_ASSERT_C(request->IsError(), static_cast<int>(request->Stage));
        UNIT_ASSERT_EQUAL(request->GetErrorText(), "Invalid http header");
    }

    Y_UNIT_TEST(ValidURLWithSpecialChars) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "GET /test?key=value&foo=bar%20baz#fragment HTTP/1.1\r\nHost: test\r\n\r\n");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Done);
        UNIT_ASSERT_EQUAL(request->Method, "GET");
        UNIT_ASSERT_EQUAL(request->URL, "/test?key=value&foo=bar%20baz#fragment");
    }

    Y_UNIT_TEST(BinaryDataInResponseProtocol) {
        NHttp::THttpIncomingResponsePtr response = new NHttp::THttpIncomingResponse(nullptr);
        EatPartialString(response, "HT\x01P/1.1 200 OK\r\nConnection: close\r\n\r\n");
        UNIT_ASSERT_C(response->IsError(), static_cast<int>(response->Stage));
        UNIT_ASSERT_EQUAL(response->GetErrorText(), "Invalid http protocol");
    }

    Y_UNIT_TEST(BinaryDataInResponseStatus) {
        NHttp::THttpIncomingResponsePtr response = new NHttp::THttpIncomingResponse(nullptr);
        TString binaryStatus = "2\x80" "0";
        EatPartialString(response, "HTTP/1.1 " + binaryStatus + " OK\r\nConnection: close\r\n\r\n");
        UNIT_ASSERT_C(response->IsError(), static_cast<int>(response->Stage));
        UNIT_ASSERT_EQUAL(response->GetErrorText(), "Invalid http status");
    }

    Y_UNIT_TEST(BinaryDataInResponseMessage) {
        NHttp::THttpIncomingResponsePtr response = new NHttp::THttpIncomingResponse(nullptr);
        TString binaryMessage = "O\x01K";
        EatPartialString(response, "HTTP/1.1 200 " + binaryMessage + "\r\nConnection: close\r\n\r\n");
        UNIT_ASSERT_C(response->IsError(), static_cast<int>(response->Stage));
        UNIT_ASSERT_EQUAL(response->GetErrorText(), "Invalid http message");
    }

    Y_UNIT_TEST(BasicPost) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "POST /Url HTTP/1.1\r\nConnection: close\r\nContent-Length: 13\r\n\r\nthis is test.");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Done);
        UNIT_ASSERT_EQUAL(request->Method, "POST");
        UNIT_ASSERT_EQUAL(request->URL, "/Url");
        UNIT_ASSERT_EQUAL(request->Connection, "close");
        UNIT_ASSERT_EQUAL(request->Protocol, "HTTP");
        UNIT_ASSERT_EQUAL(request->Version, "1.1");
        UNIT_ASSERT_EQUAL(request->TransferEncoding, "");
        UNIT_ASSERT_EQUAL(request->Body, "this is test.");
    }

    Y_UNIT_TEST(BasicParsingChunkedBodyResponse) {
        NHttp::THttpOutgoingRequestPtr request = nullptr; //new NHttp::THttpOutgoingRequest();
        NHttp::THttpIncomingResponsePtr response = new NHttp::THttpIncomingResponse(request);
        EatPartialString(response, "HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nthis\r\n4\r\n is \r\n5\r\ntest.\r\n0\r\n\r\n");
        UNIT_ASSERT_EQUAL(response->Stage, NHttp::THttpIncomingResponse::EParseStage::Done);
        UNIT_ASSERT_EQUAL(response->Status, "200");
        UNIT_ASSERT_EQUAL(response->Connection, "close");
        UNIT_ASSERT_EQUAL(response->Protocol, "HTTP");
        UNIT_ASSERT_EQUAL(response->Version, "1.1");
        UNIT_ASSERT_EQUAL(response->TransferEncoding, "chunked");
        UNIT_ASSERT_EQUAL(response->Body, "this is test.");
    }

    Y_UNIT_TEST(InvalidParsingChunkedBody) {
        NHttp::THttpOutgoingRequestPtr request = nullptr; //new NHttp::THttpOutgoingRequest();
        NHttp::THttpIncomingResponsePtr response = new NHttp::THttpIncomingResponse(request);
        EatPartialString(response, "HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nthis\r\n4\r\n is \r\n5\r\ntest.\r\n0\r\n\r\n");
        UNIT_ASSERT(response->IsError());
    }

    Y_UNIT_TEST(AdvancedParsingChunkedBody) {
        NHttp::THttpOutgoingRequestPtr request = nullptr; //new NHttp::THttpOutgoingRequest();
        NHttp::THttpIncomingResponsePtr response = new NHttp::THttpIncomingResponse(request);
        EatPartialString(response, "HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n6\r\nthis\r\n\r\n4\r\n is \r\n5\r\ntest.\r\n0\r\n\r\n");
        UNIT_ASSERT_EQUAL(response->Stage, NHttp::THttpIncomingResponse::EParseStage::Done);
        UNIT_ASSERT_EQUAL(response->Status, "200");
        UNIT_ASSERT_EQUAL(response->Connection, "close");
        UNIT_ASSERT_EQUAL(response->Protocol, "HTTP");
        UNIT_ASSERT_EQUAL(response->Version, "1.1");
        UNIT_ASSERT_EQUAL(response->TransferEncoding, "chunked");
        UNIT_ASSERT_EQUAL(response->Body, "this\r\n is test.");
    }

    Y_UNIT_TEST(TestStreamingCompress1) {
        NHttp::TCompressContext compressContext;
        compressContext.InitCompress("deflate");
        std::vector<TString> compressedData;
        TString originalData;
        {
            TString data = "something very long";
            compressedData.push_back(compressContext.Compress(data, false));
            originalData += data;
        }
        {
            TString data = " to compress with deflate algorithm. ";
            compressedData.push_back(compressContext.Compress(data, false));
            originalData += data;
        }
        {
            TString data = "something very long to compress with deflate algorithm.";
            compressedData.push_back(compressContext.Compress(data, true));
            originalData += data;
        }
        NHttp::TCompressContext decompressContext;
        decompressContext.InitDecompress("deflate");
        TString decompressedData;
        for (const auto& chunk : compressedData) {
            decompressedData += decompressContext.Decompress(chunk);
        }
        UNIT_ASSERT_VALUES_EQUAL(originalData, decompressedData);
    }

    Y_UNIT_TEST(TestStreamingCompress2) {
        NHttp::TCompressContext compressContext;
        compressContext.InitCompress("gzip");
        std::vector<TString> compressedData;
        TString originalData;
        {
            TString data = "something very long";
            compressedData.push_back(compressContext.Compress(data, false));
            originalData += data;
        }
        {
            TString data = " to compress with deflate algorithm. ";
            compressedData.push_back(compressContext.Compress(data, false));
            originalData += data;
        }
        {
            TString data = "something very long to compress with deflate algorithm.";
            compressedData.push_back(compressContext.Compress(data, true));
            originalData += data;
        }
        NHttp::TCompressContext decompressContext;
        decompressContext.InitDecompress("gzip");
        TString decompressedData;
        for (const auto& chunk : compressedData) {
            decompressedData += decompressContext.Decompress(chunk);
        }
        UNIT_ASSERT_VALUES_EQUAL(originalData, decompressedData);
    }

    Y_UNIT_TEST(TestStreamingCompress3) {
        NHttp::TCompressContext compressContext;
        compressContext.InitCompress("gzip");
        std::vector<TString> compressedData;
        TString originalData;
        {
            TString data = "something very long";
            compressedData.push_back(compressContext.Compress(data, false));
            originalData += data;
        }
        {
            TString data = " to compress with deflate algorithm. ";
            compressedData.push_back(compressContext.Compress(data, false));
            originalData += data;
        }
        {
            compressedData.push_back(compressContext.Compress({}, true));
        }
        NHttp::TCompressContext decompressContext;
        decompressContext.InitDecompress("gzip");
        TString decompressedData;
        for (const auto& chunk : compressedData) {
            decompressedData += decompressContext.Decompress(chunk);
        }
        UNIT_ASSERT_VALUES_EQUAL(originalData, decompressedData);
    }

    Y_UNIT_TEST(TestStreamingCompress4) {
        NHttp::TCompressContext compressContext;
        compressContext.InitCompress("gzip");
        std::vector<TString> compressedData;
        TString originalData;
        {
            TString data = "something very long";
            compressedData.push_back(compressContext.Compress(data, false));
            originalData += data;
        }
        {
            TString data;
            for (size_t j = 0; j < 100000; ++j) {
                data.append(1, 'A' + (rand() % 26)); // random character from A-Z
            }
            compressedData.push_back(compressContext.Compress(data, false));
            originalData += data;
        }
        {
            TString data;
            for (size_t j = 0; j < 500000; ++j) {
                data.append(1, 'a' + (rand() % 26)); // random character from a-z
            }
            compressedData.push_back(compressContext.Compress(data, true));
            originalData += data;
        }
        NHttp::TCompressContext decompressContext;
        decompressContext.InitDecompress("gzip");
        TString decompressedData;
        for (const auto& chunk : compressedData) {
            decompressedData += decompressContext.Decompress(chunk);
        }
        UNIT_ASSERT_VALUES_EQUAL(originalData, decompressedData);
    }

    Y_UNIT_TEST(CreateCompressedResponse) {
        std::vector<TString> compressContentTypes = {"text/plain"};
        std::shared_ptr<NHttp::TPrivateEndpointInfo> endpoint(std::make_shared<NHttp::TPrivateEndpointInfo>(compressContentTypes));
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(endpoint, {});
        EatPartialString(request, "GET /Url HTTP/1.1\r\nConnection: close\r\nAccept-Encoding: gzip, deflate\r\n\r\n");
        NHttp::THttpOutgoingResponsePtr response = new NHttp::THttpOutgoingResponse(request, "HTTP", "1.1", "200", "OK");
        response->Set("Content-Type", "text/plain");
        TString compressedBody = "something very long to compress with deflate algorithm. something very long to compress with deflate algorithm.";
        UNIT_ASSERT(response->EnableCompression());
        size_t size1 = response->Size();
        response->SetBody(compressedBody);
        size_t size2 = response->Size();
        size_t compressedBodySize = size2 - size1;
        UNIT_ASSERT_VALUES_EQUAL("gzip", response->ContentEncoding);
        UNIT_ASSERT(compressedBodySize < compressedBody.size());
        NHttp::THttpOutgoingResponsePtr response2 = response->Duplicate(request);
        UNIT_ASSERT_VALUES_EQUAL(response->Headers, response2->Headers);
        UNIT_ASSERT_VALUES_EQUAL(response->Body, response2->Body);
        UNIT_ASSERT_VALUES_EQUAL(response->ContentLength, response2->ContentLength);
        UNIT_ASSERT_VALUES_EQUAL(response->Size(), response2->Size());
    }

    Y_UNIT_TEST(BasicPartialParsing) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "GET /test HTTP/1.1\r\nHost: test\r\nSome-Header: 32344\r\n\r\n");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Done);
        UNIT_ASSERT_EQUAL(request->Method, "GET");
        UNIT_ASSERT_EQUAL(request->URL, "/test");
        UNIT_ASSERT_EQUAL(request->Protocol, "HTTP");
        UNIT_ASSERT_EQUAL(request->Version, "1.1");
        UNIT_ASSERT_EQUAL(request->Host, "test");
        UNIT_ASSERT_EQUAL(request->Headers, "Host: test\r\nSome-Header: 32344\r\n\r\n");
    }

    Y_UNIT_TEST(BasicPartialParsingChunkedBody) {
        NHttp::THttpOutgoingRequestPtr request = nullptr; //new NHttp::THttpOutgoingRequest();
        NHttp::THttpIncomingResponsePtr response = new NHttp::THttpIncomingResponse(request);
        EatPartialString(response, "HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nthis\r\n4\r\n is \r\n5\r\ntest.\r\n0\r\n\r\n");
        UNIT_ASSERT_EQUAL(response->Stage, NHttp::THttpIncomingResponse::EParseStage::Done);
        UNIT_ASSERT_EQUAL(response->Status, "200");
        UNIT_ASSERT_EQUAL(response->Connection, "close");
        UNIT_ASSERT_EQUAL(response->Protocol, "HTTP");
        UNIT_ASSERT_EQUAL(response->Version, "1.1");
        UNIT_ASSERT_EQUAL(response->TransferEncoding, "chunked");
        UNIT_ASSERT_EQUAL(response->Body, "this is test.");
    }

    Y_UNIT_TEST(BasicParsingContentLength0) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "GET /test HTTP/1.1\r\nHost: test\r\nContent-Length: 0\r\n\r\n");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Done);
        UNIT_ASSERT_EQUAL(request->Method, "GET");
        UNIT_ASSERT_EQUAL(request->URL, "/test");
        UNIT_ASSERT_EQUAL(request->Protocol, "HTTP");
        UNIT_ASSERT_EQUAL(request->Version, "1.1");
        UNIT_ASSERT_EQUAL(request->Host, "test");
        UNIT_ASSERT_EQUAL(request->Headers, "Host: test\r\nContent-Length: 0\r\n\r\n");
    }
    Y_UNIT_TEST(OverflowingContentLengthRequest) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "POST /test HTTP/1.1\r\nHost: test\r\nContent-Length: 2147483648\r\n\r\nhello");
        UNIT_ASSERT_C(request->IsError(), static_cast<int>(request->Stage));
        UNIT_ASSERT_EQUAL(request->GetErrorText(), "Invalid content body");
    }

    Y_UNIT_TEST(SizeTOverflowContentLengthRequest) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "POST /test HTTP/1.1\r\nHost: test\r\nContent-Length: 99999999999999999999\r\n\r\nhello");
        UNIT_ASSERT_C(request->IsError(), static_cast<int>(request->Stage));
        UNIT_ASSERT_EQUAL(request->GetErrorText(), "Invalid content body");
    }

    Y_UNIT_TEST(PlusSignContentLengthRequest) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "POST /test HTTP/1.1\r\nHost: test\r\nContent-Length: +5\r\n\r\nhello");
        UNIT_ASSERT_C(request->IsError(), static_cast<int>(request->Stage));
        UNIT_ASSERT_EQUAL(request->GetErrorText(), "Invalid content body");
    }

    Y_UNIT_TEST(OverflowingContentLengthResponse) {
        NHttp::THttpIncomingResponsePtr response = new NHttp::THttpIncomingResponse(nullptr);
        EatPartialString(response, "HTTP/1.1 200 OK\r\nContent-Length: 2147483648\r\n\r\nhello");
        UNIT_ASSERT_C(response->IsError(), static_cast<int>(response->Stage));
        UNIT_ASSERT_EQUAL(response->GetErrorText(), "Invalid content body");
    }

    Y_UNIT_TEST(AdvancedParsing) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatWholeString(request, "GE");
        EatWholeString(request, "T");
        EatWholeString(request, " ");
        EatWholeString(request, "/test");
        EatWholeString(request, " HTTP/1.1\r");
        EatWholeString(request, "\nHo");
        EatWholeString(request, "st: test");
        EatWholeString(request, "\r\n");
        EatWholeString(request, "Some-Header: 32344\r\n\r");
        EatWholeString(request, "\n");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Done);
        UNIT_ASSERT_EQUAL(request->Method, "GET");
        UNIT_ASSERT_EQUAL(request->URL, "/test");
        UNIT_ASSERT_EQUAL(request->Protocol, "HTTP");
        UNIT_ASSERT_EQUAL(request->Version, "1.1");
        UNIT_ASSERT_EQUAL(request->Host, "test");
        UNIT_ASSERT_EQUAL(request->Headers, "Host: test\r\nSome-Header: 32344\r\n\r\n");
    }

    Y_UNIT_TEST(AdvancedPartialParsing) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatPartialString(request, "GE");
        EatPartialString(request, "T");
        EatPartialString(request, " ");
        EatPartialString(request, "/test");
        EatPartialString(request, " HTTP/1.1\r");
        EatPartialString(request, "\nHo");
        EatPartialString(request, "st: test");
        EatPartialString(request, "\r\n");
        EatPartialString(request, "Some-Header: 32344\r\n\r");
        EatPartialString(request, "\n");
        UNIT_ASSERT_EQUAL(request->Stage, NHttp::THttpIncomingRequest::EParseStage::Done);
        UNIT_ASSERT_EQUAL(request->Method, "GET");
        UNIT_ASSERT_EQUAL(request->URL, "/test");
        UNIT_ASSERT_EQUAL(request->Protocol, "HTTP");
        UNIT_ASSERT_EQUAL(request->Version, "1.1");
        UNIT_ASSERT_EQUAL(request->Host, "test");
        UNIT_ASSERT_EQUAL(request->Headers, "Host: test\r\nSome-Header: 32344\r\n\r\n");
    }

    Y_UNIT_TEST(BasicRenderBodyWithHeadersAndCookies) {
        NHttp::THttpOutgoingRequestPtr request = NHttp::THttpOutgoingRequest::CreateRequestGet("http://www.yandex.ru/data/url");
        NHttp::THeadersBuilder headers;
        NHttp::TCookiesBuilder cookies;
        cookies.Set("cookie1", "123456");
        cookies.Set("cookie2", "45678");
        headers.Set("Cookie", cookies.Render());
        request->Set(headers);
        TString requestData = request->AsString();
        UNIT_ASSERT_VALUES_EQUAL(requestData, "GET /data/url HTTP/1.1\r\nHost: www.yandex.ru\r\nAccept: */*\r\nCookie: cookie1=123456; cookie2=45678;\r\n");
    }

    Y_UNIT_TEST(BasicRenderOutgoingResponse) {
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest();
        EatWholeString(request, "GET /test HTTP/1.1\r\nHost: test\r\nSome-Header: 32344\r\n\r\n");

        NHttp::THttpOutgoingResponsePtr httpResponseOk = request->CreateResponseOK("response ok");
        UNIT_ASSERT_EQUAL(httpResponseOk->Stage, NHttp::THttpOutgoingResponse::ERenderStage::Done);
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseOk->Status, "200");
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseOk->Message, "OK");
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseOk->ContentType, "text/html");
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseOk->Body, "response ok");

        NHttp::THttpOutgoingResponsePtr httpResponseBadRequest = request->CreateResponseBadRequest();
        UNIT_ASSERT_EQUAL(httpResponseBadRequest->Stage, NHttp::THttpOutgoingResponse::ERenderStage::Done);
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseBadRequest->Status, "400");
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseBadRequest->Message, "Bad Request");
        UNIT_ASSERT(httpResponseBadRequest->ContentType.empty());
        UNIT_ASSERT(httpResponseBadRequest->Body.empty());

        NHttp::THttpOutgoingResponsePtr httpResponseNotFound = request->CreateResponseNotFound();
        UNIT_ASSERT_EQUAL(httpResponseNotFound->Stage, NHttp::THttpOutgoingResponse::ERenderStage::Done);
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseNotFound->Status, "404");
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseNotFound->Message, "Not Found");
        UNIT_ASSERT(httpResponseNotFound->ContentType.empty());
        UNIT_ASSERT(httpResponseNotFound->Body.empty());

        NHttp::THttpOutgoingResponsePtr httpResponseServiceUnavailable = request->CreateResponseServiceUnavailable();
        UNIT_ASSERT_EQUAL(httpResponseServiceUnavailable->Stage, NHttp::THttpOutgoingResponse::ERenderStage::Done);
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseServiceUnavailable->Status, "503");
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseServiceUnavailable->Message, "Service Unavailable");
        UNIT_ASSERT(httpResponseServiceUnavailable->ContentType.empty());
        UNIT_ASSERT(httpResponseServiceUnavailable->Body.empty());

        NHttp::THttpOutgoingResponsePtr httpResponseGatewayTimeout = request->CreateResponseGatewayTimeout("gateway timeout body");
        UNIT_ASSERT_EQUAL(httpResponseGatewayTimeout->Stage, NHttp::THttpOutgoingResponse::ERenderStage::Done);
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseGatewayTimeout->Status, "504");
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseGatewayTimeout->Message, "Gateway Timeout");
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseGatewayTimeout->ContentType, "text/html");
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseGatewayTimeout->Body, "gateway timeout body");

        NHttp::THttpOutgoingResponsePtr httpIncompleteResponse = request->CreateIncompleteResponse("401", "Unauthorized");
        UNIT_ASSERT_EQUAL(httpIncompleteResponse->Stage, NHttp::THttpOutgoingResponse::ERenderStage::Header);
        UNIT_ASSERT_STRINGS_EQUAL(httpIncompleteResponse->Status, "401");
        UNIT_ASSERT_STRINGS_EQUAL(httpIncompleteResponse->Message, "Unauthorized");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->CreateResponse("401", "Unauthorized");
        UNIT_ASSERT_EQUAL(httpResponse->Stage, NHttp::THttpOutgoingResponse::ERenderStage::Done);
        UNIT_ASSERT_STRINGS_EQUAL(httpResponse->Status, "401");
        UNIT_ASSERT_STRINGS_EQUAL(httpResponse->Message, "Unauthorized");

        NHttp::THeadersBuilder headers;
        NHttp::TCookiesBuilder cookies;
        cookies.Set("cookie1", "123456");
        headers.Set("Set-Cookie", cookies.Render());
        headers.Set("Location", "http://www.yandex.ru/data/url");

        NHttp::THttpOutgoingResponsePtr httpResponseRedirect = request->CreateResponse("302", "Found", headers);
        UNIT_ASSERT_EQUAL(httpResponseRedirect->Stage, NHttp::THttpOutgoingResponse::ERenderStage::Done);
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseRedirect->Status, "302");
        UNIT_ASSERT_STRINGS_EQUAL(httpResponseRedirect->Message, "Found");
        UNIT_ASSERT_STRING_CONTAINS(httpResponseRedirect->Headers, "Set-Cookie: cookie1=123456;");
        UNIT_ASSERT_STRING_CONTAINS(httpResponseRedirect->Headers, "Location: http://www.yandex.ru/data/url");
    }

    Y_UNIT_TEST(BasicRunning4) {
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
        //actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_DEBUG);

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://127.0.0.1:" + ToString(port) + "/test");
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nTransfer-Encoding: chunked\r\n\r\n6\r\npassed\r\n0\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response->Response->Status, "200");
        UNIT_ASSERT_EQUAL(response->Response->Body, "passed");
    }

    Y_UNIT_TEST(SensorsKeepOnlyTimeMs) {
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();

        auto registry = std::make_shared<NMonitoring::TMetricRegistry>();
        NActors::TActorId proxyId = actorSystem.Register(NHttp::CreateHttpProxy(registry));
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        UNIT_ASSERT(actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle, TDuration::Seconds(10)));

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://127.0.0.1:" + ToString(port) + "/test");
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest)), 0, true);
        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle, TDuration::Seconds(10));
        UNIT_ASSERT(request);
        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nContent-Length: 6\r\n\r\npassed");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);
        auto* response = GrabHttpReply<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(actorSystem, clientId, handle);
        UNIT_ASSERT_EQUAL(response->Response->Status, "200");

        // Both connections report their sensors to the proxy once the reply is built.
        THolder<NMonitoring::TCollectingConsumer> sensors;
        for (TInstant deadline = TInstant::Now() + TDuration::Seconds(10); TInstant::Now() < deadline; Sleep(TDuration::MilliSeconds(10))) {
            sensors = MakeHolder<NMonitoring::TCollectingConsumer>();
            registry->Accept(TInstant::Zero(), sensors.Get());
            if (sensors->Metrics.size() >= 2) {
                break;
            }
        }
        // One time_ms histogram per direction, counting the one request: it replaces the count rate.
        UNIT_ASSERT_VALUES_EQUAL(sensors->Metrics.size(), 2);
        THashSet<TString> directions;
        for (const auto& metric : sensors->Metrics) {
            const auto name = metric.Labels.Find("sensor");
            const auto direction = metric.Labels.Find("direction");
            UNIT_ASSERT(name && direction);
            UNIT_ASSERT_VALUES_EQUAL(name->Value(), "time_ms");
            UNIT_ASSERT(metric.Opts.MemOnly);
            directions.insert(TString(direction->Value()));
            const auto* histogram = (*metric.Values)[0].GetValue().AsHistogram();
            ui64 requests = 0;
            for (ui32 i = 0; i < histogram->Count(); ++i) {
                requests += histogram->Value(i);
            }
            UNIT_ASSERT_VALUES_EQUAL(requests, 1);
        }
        UNIT_ASSERT_VALUES_EQUAL(directions.size(), 2);
    }

    Y_UNIT_TEST(BasicRunning6) {
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
        //actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_DEBUG);

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://[::1]:" + ToString(port) + "/test");
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nTransfer-Encoding: chunked\r\n\r\n6\r\npassed\r\n0\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response->Response->Status, "200");
        UNIT_ASSERT_EQUAL(response->Response->Body, "passed");
    }

    Y_UNIT_TEST(TlsRunning) {
        constexpr ui64 requestCookie = 0x0123456789ABCDEFULL;
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();

        TString certificateContent = R"___(-----BEGIN PRIVATE KEY-----
MIIEvwIBADANBgkqhkiG9w0BAQEFAASCBKkwggSlAgEAAoIBAQCzRZjodO7Aqe1w
RyOj6kG6g2nn8ZGAxfao4mLT0jDTbVksrhV/h2s3uldLkFo5WrNQ8WZe+iIbXeFL
s8tO6hslzreo9sih2IHoRcH5KnS/6YTqVhRTJb1jE2dM8NwYbwTi+T2Pe0FrBPjI
kgVO50gAtYl9C+fc715uZiSKW+rRlP5OoFTwxrOjiU27RPZjFYyWK9wTI1Es9uRr
lbZbLl5cY6dK2J1AViRraaYKCWO26VbOPWLsY4OD3e+ZXIc3OMCz6Yb0wmRPeJ60
bbbkGfI8O27kDdv69MAWHIm0yYMzKEnom1dce7rNQNDEqJfocsYIsg+EvayT1yQ9
KTBegw7LAgMBAAECggEBAKaOCrotqYQmXArsjRhFFDwMy+BKdzyEr93INrlFl0dX
WHpCYobRcbOc1G3H94tB0UdqgAnNqtJyLlb+++ydZAuEOu4oGc8EL+10ofq0jzOd
6Xct8kQt0/6wkFDTlii9PHUDy0X65ZRgUiNGRtg/2I2QG+SpowmI+trm2xwQueFs
VaWrjc3cVvXx0b8Lu7hqZUv08kgC38stzuRk/n2T5VWSAr7Z4ZWQbO918Dv35HUw
Wy/0jNUFP9CBCvFJ4l0OoH9nYhWFG+HXWzNdw6/Hca4jciRKo6esCiOZ9uWYv/ec
/NvX9rgFg8G8/SrTisX10+Bbeq+R1RKwq/IG409TH4ECgYEA14L+3QsgNIUMeYAx
jSCyk22R/tOHI1BM+GtKPUhnwHlAssrcPcxXMJovl6WL93VauYjym0wpCz9urSpA
I2CqTsG8GYciA6Dr3mHgD6cK0jj9UPAU6EnZ5S0mjhPqKZqutu9QegzD2uESvuN8
36xezwQthzAf0nI/P3sJGjVXjikCgYEA1POm5xcV6SmM6HnIdadEebhzZIJ9TXQz
ry3Jj3a7CKyD5C7fAdkHUTCjgT/2ElxPi9ABkZnC+d/cW9GtJFa0II5qO/agm3KQ
ZXYiutu9A7xACHYFXRiJEjVUdGG9dKMVOHUEa8IHEgrrcUVM/suy/GgutywIfaXs
y58IFP24K9MCgYEAk6zjz7wL+XEiNy+sxLQfKf7vB9sSwxQHakK6wHuY/L8Zomp3
uLEJHfjJm/SIkK0N2g0JkXkCtv5kbKyC/rsCeK0wo52BpVLjzaLr0k34kE0U6B1b
dkEE2pGx1bG3x4KDLj+Wuct9ecK5Aa0IqIyI+vo16GkFpUM8K9e3SQo8UOECgYEA
sCZYAkILYtJ293p9giz5rIISGasDAUXE1vxWBXEeJ3+kneTTnZCrx9Im/ewtnWR0
fF90XL9HFDDD88POqAd8eo2zfKR2l/89SGBfPBg2EtfuU9FkgGyiPciVcqvC7q9U
B15saMKX3KnhtdGwbfeLt9RqCCTJZT4SUSDcq5hwdvcCgYAxY4Be8mNipj8Cgg22
mVWSolA0TEzbtUcNk6iGodpi+Z0LKpsPC0YRqPRyh1K+rIltG1BVdmUBHcMlOYxl
lWWvbJH6PkJWy4n2MF7PO45kjN3pPZg4hgH63JjZeAineBwEArUGb9zHnvzcdRvF
wuQ2pZHL/HJ0laUSieHDJ5917w==
-----END PRIVATE KEY-----


-----BEGIN CERTIFICATE-----
MIIDjTCCAnWgAwIBAgIURt5IBx0J3xgEaQvmyrFH2A+NkpMwDQYJKoZIhvcNAQEL
BQAwVjELMAkGA1UEBhMCUlUxDzANBgNVBAgMBk1vc2NvdzEPMA0GA1UEBwwGTW9z
Y293MQ8wDQYDVQQKDAZZYW5kZXgxFDASBgNVBAMMC3Rlc3Qtc2VydmVyMB4XDTE5
MDkyMDE3MTQ0MVoXDTQ3MDIwNDE3MTQ0MVowVjELMAkGA1UEBhMCUlUxDzANBgNV
BAgMBk1vc2NvdzEPMA0GA1UEBwwGTW9zY293MQ8wDQYDVQQKDAZZYW5kZXgxFDAS
BgNVBAMMC3Rlc3Qtc2VydmVyMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKC
AQEAs0WY6HTuwKntcEcjo+pBuoNp5/GRgMX2qOJi09Iw021ZLK4Vf4drN7pXS5Ba
OVqzUPFmXvoiG13hS7PLTuobJc63qPbIodiB6EXB+Sp0v+mE6lYUUyW9YxNnTPDc
GG8E4vk9j3tBawT4yJIFTudIALWJfQvn3O9ebmYkilvq0ZT+TqBU8Mazo4lNu0T2
YxWMlivcEyNRLPbka5W2Wy5eXGOnStidQFYka2mmCgljtulWzj1i7GODg93vmVyH
NzjAs+mG9MJkT3ietG225BnyPDtu5A3b+vTAFhyJtMmDMyhJ6JtXXHu6zUDQxKiX
6HLGCLIPhL2sk9ckPSkwXoMOywIDAQABo1MwUTAdBgNVHQ4EFgQUDv/xuJ4CvCgG
fPrZP3hRAt2+/LwwHwYDVR0jBBgwFoAUDv/xuJ4CvCgGfPrZP3hRAt2+/LwwDwYD
VR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAQEAinKpMYaA2tjLpAnPVbjy
/ZxSBhhB26RiQp3Re8XOKyhTWqgYE6kldYT0aXgK9x9mPC5obQannDDYxDc7lX+/
qP/u1X81ZcDRo/f+qQ3iHfT6Ftt/4O3qLnt45MFM6Q7WabRm82x3KjZTqpF3QUdy
tumWiuAP5DMd1IRDtnKjFHO721OsEsf6NLcqdX89bGeqXDvrkwg3/PNwTyW5E7cj
feY8L2eWtg6AJUnIBu11wvfzkLiH3QKzHvO/SIZTGf5ihDsJ3aKEE9UNauTL3bVc
CRA/5XcX13GJwHHj6LCoc3sL7mt8qV9HKY2AOZ88mpObzISZxgPpdKCfjsrdm63V
6g==
-----END CERTIFICATE-----)___";

        TTempFileHandle certificateFile;

        certificateFile.Write(certificateContent.data(), certificateContent.size());

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);

        THolder<NHttp::TEvHttpProxy::TEvAddListeningPort> add = THolder(NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port));
        ///////// https configuration
        add->Secure = true;
        add->CertificateFile = certificateFile.Name();
        add->PrivateKeyFile = certificateFile.Name();
        /////////
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), add.Release()), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("https://[::1]:" + ToString(port) + "/test");
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest), 0, requestCookie), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nTransfer-Encoding: chunked\r\n\r\n6\r\npassed\r\n0\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = GrabHttpReply<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(actorSystem, clientId, handle);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, requestCookie);
        UNIT_ASSERT_VALUES_EQUAL(response->Request.Get(), httpRequest.Get());

        UNIT_ASSERT_EQUAL(response->Response->Status, "200");
        UNIT_ASSERT_EQUAL(response->Response->Body, "passed");
    }

    /*Y_UNIT_TEST(AdvancedRunning) {
        THolder<NActors::TActorSystemSetup> setup = MakeHolder<NActors::TActorSystemSetup>();
        setup->NodeId = 1;
        setup->ExecutorsCount = 1;
        setup->Executors = new TAutoPtr<NActors::IExecutorPool>[1];
        setup->Executors[0] = new NActors::TBasicExecutorPool(0, 2, 10);
        setup->Scheduler = new NActors::TBasicSchedulerThread(NActors::TSchedulerConfig(512, 100));
        NActors::TActorSystem actorSystem(setup);
        actorSystem.Start();
        NHttp::THttpProxy* incomingProxy = new NHttp::THttpProxy();
        NActors::TActorId incomingProxyId = actorSystem.Register(incomingProxy);
        actorSystem.Send(incomingProxyId, new NHttp::TEvHttpProxy::TEvAddListeningPort(13337));

        NHttp::THttpProxy* outgoingProxy = new NHttp::THttpProxy();
        NActors::TActorId outgoingProxyId = actorSystem.Register(outgoingProxy);

        THolder<NHttp::THttpStaticStringRequest> httpRequest = MakeHolder<NHttp::THttpStaticStringRequest>("GET /test HTTP/1.1\r\n\r\n");
        actorSystem.Send(outgoingProxyId, new NHttp::TEvHttpProxy::TEvHttpOutgoingRequest("[::]:13337", std::move(httpRequest)));

        Sleep(TDuration::Minutes(60));
    }*/

    Y_UNIT_TEST(TooLongURL) {
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_TRACE);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        TString longUrl;
        longUrl.append(9000, 'X');
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://[::1]:" + ToString(port) + "/" + longUrl);
        httpRequest->Set("Connection", "close");
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response->Response->Status, "400");
        UNIT_ASSERT_EQUAL(response->Response->Body, "Invalid url");
    }

    Y_UNIT_TEST(TooLongHeader) {
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_TRACE);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://[::1]:" + ToString(port) + "/test");
        httpRequest->Set("Connection", "close");
        TString longHeader;
        longHeader.append(9000, 'X');
        httpRequest->Set(longHeader, "data");
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response->Response->Status, "400");
        UNIT_ASSERT_EQUAL(response->Response->Body, "Invalid http header");
    }

    Y_UNIT_TEST(HeaderWithoutAColon) {
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        actorSystem.SetUseRealInterconnect();
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://[::1]:" + ToString(port) + "/test");
        httpRequest->Append("Header-Without-A-Colon\r\n");
        httpRequest->FinishHeader();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response->Response->Status, "400");
        UNIT_ASSERT_EQUAL(response->Response->Body, "Invalid http header");
    }

    void SimulateSleep(NActors::TTestActorRuntimeBase& actorSystem, TDuration duration) {
        auto sleepEdgeActor = actorSystem.AllocateEdgeActor();
        actorSystem.Schedule(NActors::IEventHandle::Create(sleepEdgeActor, sleepEdgeActor, NActors::NewEvent<NActors::TEvents::TEvWakeup>()), duration);
        actorSystem.GrabEdgeEventRethrow<NActors::TEvents::TEvWakeup>(sleepEdgeActor);
    }

    Y_UNIT_TEST(TooManyRequests) {
        static constexpr int MaxRequestsPerSecond = 5;
        NActors::TTestActorRuntimeBase actorSystem;
        actorSystem.SetUseRealInterconnect();
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        auto* addPortEvent = NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port);
        addPortEvent->MaxRequestsPerSecond = MaxRequestsPerSecond;
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), addPortEvent), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        for (int i = 0; i < MaxRequestsPerSecond + 1; ++i) {
            actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId,
                NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(NHttp::THttpOutgoingRequest::CreateRequestGet("http://[::1]:" + ToString(port) + "/test"))), 0, true);
        }

        for (int i = 0; i < MaxRequestsPerSecond ; ++i) {
            // ok
            NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);
            UNIT_ASSERT_EQUAL(request->Request->URL, "/test");
        }

        {
            // error
            NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);
            UNIT_ASSERT_EQUAL(response->Response->Status, "429");
            UNIT_ASSERT_EQUAL(response->Response->Message, "Too Many Requests");
        }

        SimulateSleep(actorSystem, TDuration::Seconds(1));

        for (int i = 0; i < MaxRequestsPerSecond + 1; ++i) {
            actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId,
                NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(NHttp::THttpOutgoingRequest::CreateRequestGet("http://[::1]:" + ToString(port) + "/test"))), 0, true);
        }

        for (int i = 0; i < MaxRequestsPerSecond ; ++i) {
            // ok
            NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);
            UNIT_ASSERT_EQUAL(request->Request->URL, "/test");
        }

        {
            // error
            NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);
            UNIT_ASSERT_EQUAL(response->Response->Status, "429");
            UNIT_ASSERT_EQUAL(response->Response->Message, "Too Many Requests");
        }
    }

    Y_UNIT_TEST(ChunkedResponse1) {
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_DEBUG);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://127.0.0.1:" + ToString(port) + "/test");
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nTransfer-Encoding: chunked\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk1 = httpResponse->CreateDataChunk("pas");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk1)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk2 = httpResponse->CreateDataChunk("sed");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk2)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk3 = httpResponse->CreateDataChunk(); // end of data
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk3)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response->Error, "");
        UNIT_ASSERT_EQUAL(response->Response->Status, "200");
        UNIT_ASSERT_EQUAL(response->Response->Body, "passed");
    }

    Y_UNIT_TEST(ChunkedResponse2) {
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_DEBUG);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://127.0.0.1:" + ToString(port) + "/test");
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nTransfer-Encoding: chunked\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk1 = httpResponse->CreateDataChunk("pas");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk1)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk2 = httpResponse->CreateDataChunk("sed");
        httpDataChunk2->SetEndOfData(); // end of data
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk2)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response->Error, "");
        UNIT_ASSERT_EQUAL(response->Response->Status, "200");
        UNIT_ASSERT_EQUAL(response->Response->Body, "passed");
    }

    Y_UNIT_TEST(ChunkedResponse3) {
        constexpr ui64 requestCookie = 0xFEDCBA9876543210ULL;
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_DEBUG);
#else
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_CRIT);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://127.0.0.1:" + ToString(port) + "/test");
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest), 0, requestCookie), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nTransfer-Encoding: chunked\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk1 = httpResponse->CreateDataChunk("pas");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk1)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk2 = httpResponse->CreateDataChunk("sed");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk2)), 0, true);

        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>("error")), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = GrabHttpReply<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(actorSystem, clientId, handle);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, requestCookie);
        UNIT_ASSERT_VALUES_EQUAL(response->Request.Get(), httpRequest.Get());

        UNIT_ASSERT(response->Response->IsError());
        UNIT_ASSERT_EQUAL(response->Error, "ConnectionClosed");
    }

    Y_UNIT_TEST(StreamingResponse1) {
        constexpr ui64 requestCookie = 0xFEDCBA9876543210ULL;
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_DEBUG);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://127.0.0.1:" + ToString(port) + "/test");
        NHttp::TEvHttpProxy::TEvHttpOutgoingRequest* event = NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest);
        event->StreamContentTypes = {"text/plain"};
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, event, 0, requestCookie), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk1 = httpResponse->CreateDataChunk("pas");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk1)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk2 = httpResponse->CreateDataChunk("sed");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk2)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk3 = httpResponse->CreateDataChunk(); // end of data
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk3)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse* response = GrabHttpReply<NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse>(actorSystem, clientId, handle);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, requestCookie);

        UNIT_ASSERT_VALUES_EQUAL(response->Request.Get(), httpRequest.Get());
        const NHttp::THttpIncomingResponsePtr incomingResponse = response->Response;
        UNIT_ASSERT_EQUAL(response->Response->Status, "200");

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk1 = GrabHttpReply<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(actorSystem, clientId, handle);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, requestCookie);
        UNIT_ASSERT_VALUES_EQUAL(dataChunk1->Response.Get(), incomingResponse.Get());

        UNIT_ASSERT(!dataChunk1->Error);
        UNIT_ASSERT_EQUAL(dataChunk1->Data, "pas");
        UNIT_ASSERT_EQUAL(dataChunk1->IsEndOfData(), false);

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk2 = GrabHttpReply<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(actorSystem, clientId, handle);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, requestCookie);
        UNIT_ASSERT_VALUES_EQUAL(dataChunk2->Response.Get(), incomingResponse.Get());

        UNIT_ASSERT(!dataChunk2->Error);
        UNIT_ASSERT_EQUAL(dataChunk2->Data, "sed");
        UNIT_ASSERT_EQUAL(dataChunk2->IsEndOfData(), false);

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk3 = GrabHttpReply<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(actorSystem, clientId, handle);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, requestCookie);
        UNIT_ASSERT_VALUES_EQUAL(dataChunk3->Response.Get(), incomingResponse.Get());

        UNIT_ASSERT(!dataChunk3->Error);
        UNIT_ASSERT(!dataChunk3->Data);
        UNIT_ASSERT(dataChunk3->IsEndOfData());
    }

    Y_UNIT_TEST(StreamingResponse2) {
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_DEBUG);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://127.0.0.1:" + ToString(port) + "/test");
        NHttp::TEvHttpProxy::TEvHttpOutgoingRequest* event = NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest);
        event->StreamContentTypes = {"text/plain"};
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, event), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk1 = httpResponse->CreateDataChunk("pas");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk1)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk2 = httpResponse->CreateDataChunk("sed");
        httpDataChunk2->SetEndOfData(); // end of data
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk2)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response->Response->Status, "200");

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk1 = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);

        UNIT_ASSERT(!dataChunk1->Error);
        UNIT_ASSERT_EQUAL(dataChunk1->Data, "pas");
        UNIT_ASSERT_EQUAL(dataChunk1->IsEndOfData(), false);

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk2 = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);

        UNIT_ASSERT(!dataChunk2->Error);
        UNIT_ASSERT_EQUAL(dataChunk2->Data, "sed");
        UNIT_ASSERT_EQUAL(dataChunk2->IsEndOfData(), false);

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk3 = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);

        UNIT_ASSERT(!dataChunk3->Error);
        UNIT_ASSERT(!dataChunk3->Data);
        UNIT_ASSERT(dataChunk3->IsEndOfData());
    }

    Y_UNIT_TEST(StreamingResponse3) {
        constexpr ui64 requestCookie = 0x0123456789ABCDEFULL;
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_DEBUG);
#else
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_CRIT);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://127.0.0.1:" + ToString(port) + "/test");
        NHttp::TEvHttpProxy::TEvHttpOutgoingRequest* event = NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest);
        event->StreamContentTypes = {"text/plain"};
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, event, 0, requestCookie), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk1 = httpResponse->CreateDataChunk("pas");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk1)), 0, true);

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk2 = httpResponse->CreateDataChunk("sed");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk2)), 0, true);

        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>("error")), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse* response = GrabHttpReply<NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse>(actorSystem, clientId, handle);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, requestCookie);

        UNIT_ASSERT_VALUES_EQUAL(response->Request.Get(), httpRequest.Get());
        const NHttp::THttpIncomingResponsePtr incomingResponse = response->Response;
        UNIT_ASSERT_EQUAL(response->Response->Status, "200");

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk1 = GrabHttpReply<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(actorSystem, clientId, handle);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, requestCookie);
        UNIT_ASSERT_VALUES_EQUAL(dataChunk1->Response.Get(), incomingResponse.Get());

        UNIT_ASSERT(!dataChunk1->Error);
        UNIT_ASSERT_EQUAL(dataChunk1->Data, "pas");
        UNIT_ASSERT_EQUAL(dataChunk1->IsEndOfData(), false);

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk2 = GrabHttpReply<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(actorSystem, clientId, handle);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, requestCookie);
        UNIT_ASSERT_VALUES_EQUAL(dataChunk2->Response.Get(), incomingResponse.Get());

        UNIT_ASSERT(!dataChunk2->Error);
        UNIT_ASSERT_EQUAL(dataChunk2->Data, "sed");
        UNIT_ASSERT_EQUAL(dataChunk2->IsEndOfData(), false);

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk3 = GrabHttpReply<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(actorSystem, clientId, handle);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, requestCookie);
        UNIT_ASSERT_VALUES_EQUAL(dataChunk3->Response.Get(), incomingResponse.Get());

        UNIT_ASSERT_VALUES_EQUAL(dataChunk3->Error, "ConnectionClosed");
        UNIT_ASSERT(!dataChunk3->Data);
    }

    Y_UNIT_TEST(StreamingFatResponse1) {
        constexpr size_t ChunkSize = 65536; // 64K
        constexpr int ChunkCount = 10; // 10 chunks
        constexpr size_t TotalSize = ChunkSize * ChunkCount; // 640K
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_DEBUG);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://127.0.0.1:" + ToString(port) + "/test");
        NHttp::TEvHttpProxy::TEvHttpOutgoingRequest* event = NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest);
        event->StreamContentTypes = {"text/plain"};
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, event), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        TString originalBody;

        for (int i = 0; i < ChunkCount; ++i) {
            TString longChunk;
            longChunk.append(ChunkSize, 'X');
            originalBody += longChunk;
            NHttp::THttpOutgoingDataChunkPtr httpDataChunk = httpResponse->CreateDataChunk(longChunk);
            actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk)), 0, true);
        }

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk = httpResponse->CreateDataChunk(); // end of data
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response->Response->Status, "200");

        TString responseBody;
        for (int i = 0; i < ChunkCount; ++i) {
            NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);
            UNIT_ASSERT(!dataChunk->Error);
            UNIT_ASSERT_EQUAL(dataChunk->IsEndOfData(), false);
            responseBody.append(dataChunk->Data);
        }

        UNIT_ASSERT_VALUES_EQUAL(responseBody.size(), TotalSize);
        UNIT_ASSERT_EQUAL(responseBody, originalBody);

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);
        UNIT_ASSERT(!dataChunk->Error);
        UNIT_ASSERT(!dataChunk->Data);
        UNIT_ASSERT(dataChunk->IsEndOfData());
    }

    Y_UNIT_TEST(StreamingCompressedFatResponse1) {
        constexpr size_t ChunkSize = 65536; // 64K
        constexpr int ChunkCount = 10; // 10 chunks
        constexpr size_t TotalSize = ChunkSize * ChunkCount; // 640K
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_DEBUG);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        NHttp::TEvHttpProxy::TEvAddListeningPort* addPortEvent = NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port);
        addPortEvent->CompressContentTypes = {"text/plain"};
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), addPortEvent), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateHttpRequest("GET", "127.0.0.1:" + ToString(port), "/test");
        httpRequest->Set("Accept-Encoding", "gzip, deflate");
        NHttp::TEvHttpProxy::TEvHttpOutgoingRequest* event = NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest);
        event->StreamContentTypes = {"text/plain"};
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, event), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nContent-Type: text/plain\r\nContent-Encoding: deflate\r\nTransfer-Encoding: chunked\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        TString originalBody;

        for (int i = 0; i < ChunkCount; ++i) {
            TString longChunk;
            longChunk.append(ChunkSize, 'X');
            originalBody += longChunk;
            NHttp::THttpOutgoingDataChunkPtr httpDataChunk = httpResponse->CreateDataChunk(longChunk);
            actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk)), 0, true);
        }

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk = httpResponse->CreateDataChunk(); // end of data
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response->Response->Status, "200");

        TString responseBody;
        for (int i = 0; i < ChunkCount; ++i) {
            NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);
            UNIT_ASSERT(!dataChunk->Error);
            UNIT_ASSERT_EQUAL(dataChunk->IsEndOfData(), false);
            responseBody.append(dataChunk->Data);
        }

        UNIT_ASSERT_VALUES_EQUAL(responseBody.size(), TotalSize);
        UNIT_ASSERT_EQUAL(responseBody, originalBody);

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);
        UNIT_ASSERT(!dataChunk->Error);
        UNIT_ASSERT(!dataChunk->Data);
        UNIT_ASSERT(dataChunk->IsEndOfData());
    }

    Y_UNIT_TEST(StreamingCompressedFatRandomResponse1) {
        constexpr size_t ChunkSize = 65536; // 64K
        constexpr int ChunkCount = 10; // 10 chunks
        constexpr size_t TotalSize = ChunkSize * ChunkCount; // 640K
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_DEBUG);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        NHttp::TEvHttpProxy::TEvAddListeningPort* addPortEvent = NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port);
        addPortEvent->CompressContentTypes = {"text/plain"};
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), addPortEvent), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateHttpRequest("GET", "127.0.0.1:" + ToString(port), "/test");
        httpRequest->Set("Accept-Encoding", "gzip, deflate");
        NHttp::TEvHttpProxy::TEvHttpOutgoingRequest* event = NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest);
        event->StreamContentTypes = {"text/plain"};
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, event), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nContent-Type: text/plain\r\nContent-Encoding: deflate\r\nTransfer-Encoding: chunked\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        TString originalBody;

        for (int i = 0; i < ChunkCount; ++i) {
            TString longChunk;
            for (size_t j = 0; j < ChunkSize; ++j) {
                longChunk.append(1, 'A' + (rand() % 26)); // random character from A-Z
            }
            originalBody += longChunk;
            NHttp::THttpOutgoingDataChunkPtr httpDataChunk = httpResponse->CreateDataChunk(longChunk);
            actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk)), 0, true);
        }

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk = httpResponse->CreateDataChunk(); // end of data
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response->Response->Status, "200");

        TString responseBody;
        for (int i = 0; i < ChunkCount; ++i) {
            NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);
            UNIT_ASSERT(!dataChunk->Error);
            UNIT_ASSERT_EQUAL(dataChunk->IsEndOfData(), false);
            responseBody.append(dataChunk->Data);
        }

        UNIT_ASSERT_VALUES_EQUAL(responseBody.size(), TotalSize);
        UNIT_ASSERT_EQUAL(responseBody, originalBody);

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);
        UNIT_ASSERT(!dataChunk->Error);
        UNIT_ASSERT(!dataChunk->Data);
        UNIT_ASSERT(dataChunk->IsEndOfData());
    }

    Y_UNIT_TEST(StreamingResponseWithProgress1) {
        constexpr size_t ChunkSize = 400; // 400 bytes
        constexpr int ChunkCount = 100; // 100 chunks
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_DEBUG);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://127.0.0.1:" + ToString(port) + "/test");
        NHttp::TEvHttpProxy::TEvHttpOutgoingRequest* event = NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest);
        event->StreamContentTypes = {"text/plain"};
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, event), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        TString responseString = "HTTP/1.1 200 Found\r\nConnection: Close\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n";
        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString(responseString);
        auto response = NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse);
        response->ProgressNotificationBytes = ChunkSize; // notify for every byte
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, response), 0, true);

        NHttp::TEvHttpProxy::TEvHttpOutgoingResponseProgress* headersProgress = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponseProgress>(handle);
        UNIT_ASSERT_VALUES_EQUAL(headersProgress->Bytes, responseString.size());
        UNIT_ASSERT_VALUES_EQUAL(headersProgress->DataChunks, 0);

        ui64 totalBytes = responseString.size();

        for (int i = 0; i < ChunkCount; ++i) {
            TString longChunk(ChunkSize, 'X');
            NHttp::THttpOutgoingDataChunkPtr httpDataChunk = httpResponse->CreateDataChunk(longChunk);
            actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk)), 0, true);

            totalBytes += longChunk.size() + 7; // 7 bytes for chunk header and footer

            NHttp::TEvHttpProxy::TEvHttpOutgoingResponseProgress* chunkProgress = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponseProgress>(handle);
            UNIT_ASSERT_VALUES_EQUAL(chunkProgress->Bytes, totalBytes);
            UNIT_ASSERT_VALUES_EQUAL(chunkProgress->DataChunks, static_cast<ui64>(i + 1));
        }

        NHttp::THttpOutgoingDataChunkPtr httpDataChunk = httpResponse->CreateDataChunk(); // end of data
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk>(httpDataChunk)), 0, true);

        totalBytes += 5; // "0\r\n\r\n"

        NHttp::TEvHttpProxy::TEvHttpOutgoingResponseProgress* finalProgress = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponseProgress>(handle);
        UNIT_ASSERT_VALUES_EQUAL(finalProgress->Bytes, totalBytes);
        UNIT_ASSERT_VALUES_EQUAL(finalProgress->DataChunks, ChunkCount + 1);

        NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse* incompleteResponse = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse>(handle);

        UNIT_ASSERT_VALUES_EQUAL(incompleteResponse->Response->Status, "200");

        for (int i = 0; i < ChunkCount; ++i) {
            NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);
            UNIT_ASSERT(!dataChunk->Error);
            UNIT_ASSERT_VALUES_EQUAL(dataChunk->IsEndOfData(), false);
        }

        NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk* dataChunk = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk>(handle);
        UNIT_ASSERT(!dataChunk->Error);
        UNIT_ASSERT(!dataChunk->Data);
        UNIT_ASSERT(dataChunk->IsEndOfData());
    }

    Y_UNIT_TEST(RequestAfter307) {
        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TPortManager portManager;
        TIpPort port = portManager.GetTcpPort();
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();
#ifndef NDEBUG
        actorSystem.SetLogPriority(NActorsServices::HTTP, NActors::NLog::PRI_TRACE);
#endif

        NActors::IActor* proxy = NHttp::CreateHttpProxy();
        NActors::TActorId proxyId = actorSystem.Register(proxy);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port)), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test1", serverId)), 0, true);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test2", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest1 = NHttp::THttpOutgoingRequest::CreateRequestGet("http://127.0.0.1:" + ToString(port) + "/test1");
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest1, true)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request1 = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request1->Request->URL, "/test1");

        NHttp::THttpOutgoingResponsePtr httpResponse1 = request1->Request->CreateResponseString("HTTP/1.1 307 Temporary Redirect\r\nLocation: /test2\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse1)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response1 = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response1->Response->Status, "307");

        auto location = NHttp::THeaders(response1->Response->Headers)["Location"];
        NHttp::THttpOutgoingRequestPtr httpRequest2 = NHttp::THttpOutgoingRequest::CreateRequestGet("http://127.0.0.1:" + ToString(port) + location);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest2, true)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request2 = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);

        UNIT_ASSERT_EQUAL(request2->Request->URL, "/test2");

        NHttp::THttpOutgoingResponsePtr httpResponse2 = request2->Request->CreateResponseString("HTTP/1.1 200 Ok\r\nContent-Length: 0\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse2)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response2 = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);

        UNIT_ASSERT_EQUAL(response2->Response->Status, "200");
    }
}

Y_UNIT_TEST_SUITE(THttpProxyWithMTls) {
    // Backend that does not save anything and only signals
    // when a given substring is written to the log to avoid Sleep().
    class TSignalingLogBackend : public TLogBackend {
    public:
        TSignalingLogBackend(TStringBuf expectedSubstring)
            : ExpectedSubstring_(expectedSubstring)
        {
        }

        void WriteData(const TLogRecord& rec) override {
            if (TStringBuf(rec.Data, rec.Len).Contains(ExpectedSubstring_)) {
                Seen_.store(true);
                TGuard<TMutex> g(Mutex_);
                CondVar_.Signal();
            }
        }

        void ReopenLog() override {}

        void WaitFor(TDuration timeout) {
            TGuard<TMutex> g(Mutex_);
            CondVar_.WaitT(Mutex_, timeout, [this] { return Seen_.load(); });
        }

        bool Seen() const { return Seen_.load(); }

    private:
        TStringBuf ExpectedSubstring_;
        std::atomic<bool> Seen_{false};
        TMutex Mutex_;
        TCondVar CondVar_;
    };

    struct TMtlsTestSetup {
        TAutoPtr<TLogBackend> LogBackend;
        NKikimr::NCertTestUtils::TCertAndKey CaCertAndKey;
        NKikimr::NCertTestUtils::TCertAndKey ServerCertAndKey;
        NKikimr::NCertTestUtils::TCertAndKey ClientCertAndKey;
        NKikimr::NCertTestUtils::TCertAndKey UntrustedCaCertAndKey;
        NKikimr::NCertTestUtils::TCertAndKey UntrustedClientCertAndKey;
        TTempFileHandle CaCertFile;
        TTempFileHandle ServerCertFile;
        TTempFileHandle ServerKeyFile;
        TTempFileHandle ClientCertFile;
        TTempFileHandle ClientKeyFile;
        TTempFileHandle UntrustedCaCertFile;
        TTempFileHandle UntrustedClientCertFile;
        TTempFileHandle UntrustedClientKeyFile;
        NActors::TTestActorRuntimeBase ActorSystem;
        TPortManager PortManager;
        TIpPort Port;
        NActors::TActorId ProxyId;
        NActors::TActorId ServerId;

        TMtlsTestSetup(
            const bool useRealThreads = false,
            const bool secureConnection = true,
            TAutoPtr<TLogBackend> customLogBackend = nullptr,
            const bool clientCertificateRequired = false
        )
            : ActorSystem(1, useRealThreads)
        {
            if (customLogBackend) {
                LogBackend = std::move(customLogBackend);
            }
            // Generate certificates
            CaCertAndKey = NKikimr::NCertTestUtils::GenerateCA(NKikimr::NCertTestUtils::TProps::AsCA());
            ServerCertAndKey = NKikimr::NCertTestUtils::GenerateSignedCert(CaCertAndKey, NKikimr::NCertTestUtils::TProps::AsServer());
            ClientCertAndKey = NKikimr::NCertTestUtils::GenerateSignedCert(CaCertAndKey, NKikimr::NCertTestUtils::TProps::AsClient());

            NKikimr::NCertTestUtils::TProps untrustedCaProps = NKikimr::NCertTestUtils::TProps::AsCA();
            untrustedCaProps.CommonName = "Untrusted " + untrustedCaProps.CommonName;
            UntrustedCaCertAndKey = NKikimr::NCertTestUtils::GenerateCA(untrustedCaProps);

            NKikimr::NCertTestUtils::TProps untrustedClientProps = NKikimr::NCertTestUtils::TProps::AsClient();
            untrustedClientProps.CommonName = "Untrusted " + untrustedClientProps.CommonName;
            UntrustedClientCertAndKey = NKikimr::NCertTestUtils::GenerateSignedCert(UntrustedCaCertAndKey, untrustedClientProps);

            // Write certificates to files
            CaCertFile.Write(CaCertAndKey.Certificate.c_str(), CaCertAndKey.Certificate.size());
            ServerCertFile.Write(ServerCertAndKey.Certificate.c_str(), ServerCertAndKey.Certificate.size());
            ServerKeyFile.Write(ServerCertAndKey.PrivateKey.c_str(), ServerCertAndKey.PrivateKey.size());
            ClientCertFile.Write(ClientCertAndKey.Certificate.c_str(), ClientCertAndKey.Certificate.size());
            ClientKeyFile.Write(ClientCertAndKey.PrivateKey.c_str(), ClientCertAndKey.PrivateKey.size());
            UntrustedCaCertFile.Write(UntrustedCaCertAndKey.Certificate.c_str(), UntrustedCaCertAndKey.Certificate.size());
            UntrustedClientCertFile.Write(UntrustedClientCertAndKey.Certificate.c_str(), UntrustedClientCertAndKey.Certificate.size());
            UntrustedClientKeyFile.Write(UntrustedClientCertAndKey.PrivateKey.c_str(), UntrustedClientCertAndKey.PrivateKey.size());

            if (LogBackend) {
                ActorSystem.SetLogBackend(LogBackend);
            }
            ActorSystem.Initialize();

            NActors::IActor* proxy = NHttp::CreateHttpProxy();
            ProxyId = ActorSystem.Register(proxy);

            Port = PortManager.GetTcpPort();
            THolder<NHttp::TEvHttpProxy::TEvAddListeningPort> add = THolder(NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(Port));
            if (secureConnection) {
                add->Secure = true;
                add->CertificateFile = ServerCertFile.Name();
                add->PrivateKeyFile = ServerKeyFile.Name();
                add->CaFile = CaCertFile.Name(); // enables mTLS
                add->ClientCertificateRequired = clientCertificateRequired;
            }
            ActorSystem.Send(NActors::IEventHandle::Create(ProxyId, ActorSystem.AllocateEdgeActor(), add.Release()), 0, true);
            TAutoPtr<NActors::IEventHandle> handle;
            ActorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);

            ServerId = ActorSystem.AllocateEdgeActor();
            ActorSystem.Send(NActors::IEventHandle::Create(ProxyId, ServerId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", ServerId)), 0, true);
        }
    };

    Y_UNIT_TEST(ValidClientCertificate) {
        TMtlsTestSetup setup;

        const TString httpRequest = "GET /test HTTP/1.1\r\nHost: 127.0.0.1:" + ToString(setup.Port) + "\r\nConnection: close\r\n\r\n";
        std::thread clientThread([&setup, httpRequest]() {
            // We run it in a separate thread because GrabEdgeEvent() blocks the main thread waiting for events.
            // Without a separate thread, we would have a deadlock: main thread blocked in GrabEdgeEvent,
            // client thread blocked waiting for response from server.
            NHttp::NTest::SendTlsRequest(setup.Port, setup.ClientCertFile.Name(), setup.ClientKeyFile.Name(), setup.CaCertFile.Name(), httpRequest);
        });

        TAutoPtr<NActors::IEventHandle> handle;
        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = setup.ActorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);
        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");
        UNIT_ASSERT(!request->Request->MTlsClientCertificate.empty());

        clientThread.join();
    }

    Y_UNIT_TEST(UntrustedClientCertificate) {
        TAutoPtr<TLogBackend> backend(new TSignalingLogBackend("Connection closed - error in Accept"));
        auto* signalingBackend = dynamic_cast<TSignalingLogBackend*>(backend.Get());
        bool expectedMessageLogged = false;

        {
            // Need real threads, since we can't use GrabEdgeEvent – there's no events to detect errors
            TMtlsTestSetup setup(/* useRealThreads */ true, /* secureConnection */ true, std::move(backend));

            const TString httpRequest = "GET /test HTTP/1.1\r\nHost: 127.0.0.1:" + ToString(setup.Port) + "\r\nConnection: close\r\n\r\n";
            std::thread clientThread([&setup, httpRequest]() {
                NHttp::NTest::SendTlsRequest(setup.Port, setup.UntrustedClientCertFile.Name(), setup.UntrustedClientKeyFile.Name(), setup.CaCertFile.Name(), httpRequest);
            });
            clientThread.join();

            signalingBackend->WaitFor(TDuration::Seconds(2));
            expectedMessageLogged = signalingBackend->Seen();
        }

        UNIT_ASSERT_C(expectedMessageLogged, "No connection error happened for untrusted client");
    }

    Y_UNIT_TEST(NoClientCertificate) {
        TMtlsTestSetup setup;

        const TString httpRequest = "GET /test HTTP/1.1\r\nHost: 127.0.0.1:" + ToString(setup.Port) + "\r\nConnection: close\r\n\r\n";
        std::thread clientThread([&setup, httpRequest]() {
            // We run it in a separate thread because GrabEdgeEvent() blocks the main thread waiting for events.
            // Without a separate thread, we would have a deadlock: main thread blocked in GrabEdgeEvent,
            // client thread blocked waiting for response from server.
            NHttp::NTest::SendTlsRequest(setup.Port, "", "", setup.CaCertFile.Name(), httpRequest);
        });

        TAutoPtr<NActors::IEventHandle> handle;
        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = setup.ActorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);
        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");
        UNIT_ASSERT(request->Request->MTlsClientCertificate.empty());

        clientThread.join();
    }

    Y_UNIT_TEST(RequiredNoClientCertificate) {
        TAutoPtr<TLogBackend> backend(new TSignalingLogBackend("Connection closed - error in Accept"));
        auto* signalingBackend = dynamic_cast<TSignalingLogBackend*>(backend.Get());
        bool expectedMessageLogged = false;

        {
            TMtlsTestSetup setup(/* useRealThreads */ true, /* secureConnection */ true, std::move(backend), /* clientCertificateRequired */ true);

            const TString httpRequest = "GET /test HTTP/1.1\r\nHost: 127.0.0.1:" + ToString(setup.Port) + "\r\nConnection: close\r\n\r\n";
            std::thread clientThread([&setup, httpRequest]() {
                NHttp::NTest::SendTlsRequest(setup.Port, "", "", setup.CaCertFile.Name(), httpRequest);
            });
            clientThread.join();

            signalingBackend->WaitFor(TDuration::Seconds(2));
            expectedMessageLogged = signalingBackend->Seen();
        }

        UNIT_ASSERT_C(expectedMessageLogged, "No connection error happened without client certificate");
    }

    Y_UNIT_TEST(RequiredValidClientCertificate) {
        TMtlsTestSetup setup(/* useRealThreads */ false, /* secureConnection */ true, nullptr, /* clientCertificateRequired */ true);

        const TString httpRequest = "GET /test HTTP/1.1\r\nHost: 127.0.0.1:" + ToString(setup.Port) + "\r\nConnection: close\r\n\r\n";
        std::thread clientThread([&setup, httpRequest]() {
            NHttp::NTest::SendTlsRequest(setup.Port, setup.ClientCertFile.Name(), setup.ClientKeyFile.Name(), setup.CaCertFile.Name(), httpRequest);
        });

        TAutoPtr<NActors::IEventHandle> handle;
        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = setup.ActorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);
        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");
        UNIT_ASSERT(!request->Request->MTlsClientCertificate.empty());

        clientThread.join();
    }

    Y_UNIT_TEST(NotSecureConnection) {
        TMtlsTestSetup setup(/* useRealThreads */ false, /* secureConnection */ false);

        NActors::TActorId clientId = setup.ActorSystem.AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://[::1]:" + ToString(setup.Port) + "/test");
        setup.ActorSystem.Send(NActors::IEventHandle::Create(setup.ProxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest)), 0, true);

        TAutoPtr<NActors::IEventHandle> handle;
        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = setup.ActorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);
        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");
        UNIT_ASSERT(request->Request->MTlsClientCertificate.empty());

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 OK\r\nConnection: Close\r\n\r\n");
        setup.ActorSystem.Send(NActors::IEventHandle::Create(handle->Sender, setup.ServerId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);
        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = setup.ActorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);
        UNIT_ASSERT_EQUAL(response->Response->Status, "200");
    }

    Y_UNIT_TEST(SyncBindListensImmediately) {
        auto socket = NHttp::TryBindListeningSocket(TString(), 0);
        UNIT_ASSERT(socket);
        const auto [host, port] = BoundHostAndPort(socket);
        UNIT_ASSERT(port != 0);
        AssertCanConnect(host, port);
    }

    Y_UNIT_TEST(PreboundSocketServesHttp) {
        auto socket = NHttp::TryBindListeningSocket(TString(), 0);
        UNIT_ASSERT(socket);
        const auto [host, port] = BoundHostAndPort(socket);

        NActors::TTestActorRuntimeBase actorSystem(1, true);
        TAutoPtr<NActors::IEventHandle> handle;
        actorSystem.Initialize();

        NActors::TActorId proxyId = actorSystem.Register(NHttp::CreateHttpProxy());
        auto* addPort = NActors::NewEvent<NHttp::TEvHttpProxy::TEvAddListeningPort>(port);
        addPort->PreboundSocket = socket;
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, actorSystem.AllocateEdgeActor(), addPort), 0, true);
        actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvConfirmListen>(handle);
        UNIT_ASSERT(handle);

        NActors::TActorId serverId = actorSystem.AllocateEdgeActor();
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvRegisterHandler>("/test", serverId)), 0, true);

        NActors::TActorId clientId = actorSystem.AllocateEdgeActor();
        const TString url = host == "::1"
            ? "http://[::1]:" + ToString(port) + "/test"
            : "http://127.0.0.1:" + ToString(port) + "/test";
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet(url);
        actorSystem.Send(NActors::IEventHandle::Create(proxyId, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingRequest* request = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(handle);
        UNIT_ASSERT_EQUAL(request->Request->URL, "/test");

        NHttp::THttpOutgoingResponsePtr httpResponse = request->Request->CreateResponseString("HTTP/1.1 200 Found\r\nConnection: Close\r\nTransfer-Encoding: chunked\r\n\r\n6\r\npassed\r\n0\r\n\r\n");
        actorSystem.Send(NActors::IEventHandle::Create(handle->Sender, serverId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(httpResponse)), 0, true);

        NHttp::TEvHttpProxy::TEvHttpIncomingResponse* response = actorSystem.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(handle);
        UNIT_ASSERT_EQUAL(response->Response->Status, "200");
        UNIT_ASSERT_EQUAL(response->Response->Body, "passed");
    }

}
