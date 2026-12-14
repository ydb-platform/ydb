#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/logger/backend.h>
#include <library/cpp/logger/log.h>
#include <library/cpp/threading/future/future.h>
#include <library/cpp/string_utils/base64/base64.h>

#include "kafka_test_client.h"
#include "test_server.h"

#include <ydb/core/base/ticket_parser.h>
#include <ydb/core/audit/audit_log_service.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/library/login/sasl/scram.h>
#include <ydb/library/testlib/helpers.h>

#include <util/random/random.h>

#include <atomic>

using namespace NKafka;
using namespace NYdb;

namespace {

struct TLoginAudit {
    NThreading::TPromise<TString> FirstLine = NThreading::NewPromise<TString>();
    std::atomic<size_t> Count = 0;

    TString WaitForLine() const {
        UNIT_ASSERT_C(FirstLine.GetFuture().Wait(TDuration::Seconds(10)), "LOGIN audit record was not emitted");
        return FirstLine.GetFuture().GetValue();
    }
};

class TLoginAuditLogBackend : public TLogBackend {
public:
    explicit TLoginAuditLogBackend(std::shared_ptr<TLoginAudit> audit)
        : Audit(std::move(audit))
    {}

    void WriteData(const TLogRecord& record) override {
        if (TStringBuf(record.Data, record.Len).Contains("component=kafka-login")) {
            ++Audit->Count;
            Audit->FirstLine.TrySetValue(TString(record.Data, record.Len));
        }
    }

    void ReopenLog() override {}

private:
    std::shared_ptr<TLoginAudit> Audit;
};

NKikimr::Tests::TServerSettings::TLoggerInitializer CreateLoginAuditLogger(std::shared_ptr<TLoginAudit> audit) {
    return [audit](NKikimr::TTestActorRuntime& runtime) {
        runtime.AuditLogBackends[NKikimrConfig::TAuditConfig::TXT].emplace_back(new TLoginAuditLogBackend(audit));
    };
}

class TFailingTicketParser : public NActors::TActorBootstrapped<TFailingTicketParser> {
public:
    explicit TFailingTicketParser(bool retryable, TString logMessage = {})
        : Retryable(retryable)
        , LogMessage(std::move(logMessage))
    {}

    TFailingTicketParser(NActors::TActorId parser, NActors::TActorId recheck)
        : Retryable(true)
        , Parser(parser)
        , Recheck(recheck)
    {}

    void Bootstrap() {
        Become(&TFailingTicketParser::StateWork);
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NKikimr::TEvTicketParser::TEvAuthorizeTicket, Handle);
            case NKikimr::TEvTicketParser::TEvUpdateLoginSecurityState::EventType:
                // The original parser needs the issuer's public keys to verify the recheck.
                if (Parser) {
                    Forward(ev, Parser);
                }
                break;
        }
    }

    void Handle(NKikimr::TEvTicketParser::TEvAuthorizeTicket::TPtr& ev, const NActors::TActorContext& ctx) {
        if (Recheck && ev->Cookie) {
            Forward(ev, Recheck);
            return;
        }
        ctx.Send(ev->Sender, new NKikimr::TEvTicketParser::TEvAuthorizeTicketResult(
            ev->Get()->Ticket, NKikimr::TEvTicketParser::TError{.LogMessage = LogMessage, .Retryable = Retryable}), 0, ev->Cookie);
    }

    const bool Retryable;
    const TString LogMessage;
    const NActors::TActorId Parser;
    const NActors::TActorId Recheck;
};

class TDelayedTicketParser : public NActors::TActor<TDelayedTicketParser> {
public:
    TDelayedTicketParser() : TActor(&TDelayedTicketParser::StateWork) {}

    STFUNC(StateWork) {
        using namespace NKikimr;
        if (ev->GetTypeRewrite() == TEvTicketParser::TEvAuthorizeTicket::EventType) {
            // Deliver the existing SASL deadline before the late reply, without waiting a minute.
            Send(ev->Sender, new NActors::TEvents::TEvWakeup());
            Send(ev->Sender, new TEvTicketParser::TEvAuthorizeTicketResult(
                ev->Get<TEvTicketParser::TEvAuthorizeTicket>()->Ticket, TEvTicketParser::TError{}), 0, ev->Cookie);
        }
    }
};

} // namespace

Y_UNIT_TEST_SUITE(KafkaPlainMessage) {
    Y_UNIT_TEST_TWIN(AuditSubjectFromAuthentication, ValidPassword) {
        auto audit = std::make_shared<TLoginAudit>();
        TInsecureTestServer testServer(TTestServerSettings{
            .KafkaApiMode = "2",
            .LoggerInitializer = CreateLoginAuditLogger(audit),
        });
        TKafkaTestClient client(testServer.Port);
        client.SaslHandshake("PLAIN");
        // SASLprep removes the soft hyphen from the authentication identity.
        const auto response = client.SaslPlainAuthenticate("our\u00ADuser@/Root",
            ValidPassword ? "ourUserPassword" : "wrong-password");
        UNIT_ASSERT_VALUES_EQUAL(response->ErrorCode, static_cast<TKafkaInt16>(ValidPassword
            ? EKafkaErrors::NONE_ERROR : EKafkaErrors::SASL_AUTHENTICATION_FAILED));
        UNIT_ASSERT_STRING_CONTAINS(audit->WaitForLine(), ValidPassword ? "subject=ouruser," : "subject={none},");
    }

    Y_UNIT_TEST_TWIN(TicketParserErrorAllowsAnonymousAuthentication, Retryable) {
        auto audit = std::make_shared<TLoginAudit>();
        TInsecureTestServer testServer(TTestServerSettings{
            .KafkaApiMode = "2",
            .CheckACL = true,
            .TokenRecheckIntervalMs = 0,
            .LoggerInitializer = CreateLoginAuditLogger(audit),
        });
        auto* runtime = testServer.KikimrServer->GetRuntime();
        runtime->GetAppData().EnforceUserTokenRequirement = false;
        runtime->GetAppData().EnforceUserTokenCheckRequirement = false;
        runtime->RegisterService(NKikimr::MakeTicketParserID(), runtime->Register(new TFailingTicketParser(Retryable)));

        TKafkaTestClient client(testServer.Port);
        client.SetSocketTimeout(10);
        client.PlainAuthenticateToKafka();

        // A subsequent request must succeed on the same connection after the
        // rate-limiter context and authentication log have been initialized.
        auto response = client.ApiVersions();
        UNIT_ASSERT_VALUES_EQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        const auto& line = audit->WaitForLine();
        UNIT_ASSERT_STRING_CONTAINS(line, "subject={none},");
        UNIT_ASSERT_STRING_CONTAINS(line, "status=SUCCESS,");
        UNIT_ASSERT_STRING_CONTAINS(line, "login_user=ouruser");
        UNIT_ASSERT_STRING_CONTAINS(line, "sanitized_token=");
        UNIT_ASSERT(!line.Contains("sanitized_token={none}"));
        UNIT_ASSERT(!line.Contains("login_user_level="));
    }

    Y_UNIT_TEST(AnonymousLoginKeepsTicketForRecheck) {
        using namespace NKikimr;
        auto audit = std::make_shared<TLoginAudit>();
        TInsecureTestServer testServer(TTestServerSettings{
            .KafkaApiMode = "2",
            .CheckACL = true,
            .TokenRecheckIntervalMs = 100,
            .LoggerInitializer = CreateLoginAuditLogger(audit),
        });
        auto* runtime = testServer.KikimrServer->GetRuntime();
        runtime->GetAppData().EnforceUserTokenRequirement = false;
        runtime->GetAppData().EnforceUserTokenCheckRequirement = false;
        const auto parser = runtime->GetLocalServiceId(MakeTicketParserID());
        const auto edge = runtime->AllocateEdgeActor();
        runtime->RegisterService(MakeTicketParserID(), runtime->Register(new TFailingTicketParser(parser, edge)));

        TKafkaTestClient client(testServer.Port);
        client.PlainAuthenticateToKafka();

        // Let the real parser accept the ticket retained by the anonymous connection.
        auto recheck = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicket>(edge, TDuration::Seconds(10));
        UNIT_ASSERT(recheck);
        runtime->RegisterService(MakeTicketParserID(), parser);
        runtime->Send(new IEventHandle(parser, edge, recheck->Release().Release()));
        auto result = runtime->GrabEdgeEvent<TEvTicketParser::TEvAuthorizeTicketResult>(edge, TDuration::Seconds(10));
        UNIT_ASSERT(result);
        UNIT_ASSERT_C(!result->Get()->HasError() && result->Get()->Token, result->Get()->Error.ToString());
        const auto token = result->Get()->Token;
        runtime->Send(new IEventHandle(recheck->Sender, edge, result->Release().Release(), 0, recheck->Cookie));

        UNIT_ASSERT_VALUES_EQUAL(token->GetUserSID(), "ouruser");
        UNIT_ASSERT(!token->GetSanitizedToken().empty());
        const auto& line = audit->WaitForLine();
        UNIT_ASSERT_STRING_CONTAINS(line, "subject={none},");
        UNIT_ASSERT_STRING_CONTAINS(line, "sanitized_token=" + token->GetSanitizedToken() + ",");
    }

    Y_UNIT_TEST_TWIN(TicketParserRejectionHasNoAuthenticatedSubject, Retryable) {
        auto audit = std::make_shared<TLoginAudit>();
        TInsecureTestServer testServer(TTestServerSettings{
            .KafkaApiMode = "2",
            .CheckACL = true,
            .TokenRecheckIntervalMs = 0,
            .LoggerInitializer = CreateLoginAuditLogger(audit),
        });
        auto* runtime = testServer.KikimrServer->GetRuntime();
        runtime->GetAppData().EnforceUserTokenCheckRequirement = true;
        runtime->RegisterService(NKikimr::MakeTicketParserID(),
            runtime->Register(new TFailingTicketParser(Retryable, Retryable ? "LDAP search failed for uid=Doe, Jane" : "")));

        TKafkaTestClient client(testServer.Port);
        client.SaslHandshake("PLAIN");
        const auto response = client.SaslPlainAuthenticate("ouruser@/Root", "ourUserPassword");
        UNIT_ASSERT_VALUES_EQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::SASL_AUTHENTICATION_FAILED));
        UNIT_ASSERT(response->ErrorMessage.has_value());
        UNIT_ASSERT_VALUES_EQUAL(*response->ErrorMessage, "Authentication failure.");
        const auto& line = audit->WaitForLine();
        UNIT_ASSERT_STRING_CONTAINS(line, "subject={none},");
        UNIT_ASSERT_STRING_CONTAINS(line, "status=ERROR,");
        UNIT_ASSERT_STRING_CONTAINS(line, Retryable ? "detailed_status=UNAVAILABLE," : "detailed_status=UNAUTHORIZED,");
        UNIT_ASSERT_STRING_CONTAINS(line, Retryable
            ? R"(reason="Login ticket validation failed: LDAP search failed for uid=Doe\u002C Jane",)"
            : "reason=Login ticket validation failed,");
        UNIT_ASSERT_STRING_CONTAINS(line, "login_user=ouruser");
        UNIT_ASSERT_STRING_CONTAINS(line, "sanitized_token={none},");
        UNIT_ASSERT(!line.Contains("login_user_level="));
    }

    // Test PLAIN message with unsupported characters in username
    Y_UNIT_TEST(BadUsername) {
        TInsecureTestServer testServer("2");
        TKafkaTestClient client(testServer.Port);

        auto apiVersionsMsg = client.ApiVersions();
        UNIT_ASSERT_VALUES_EQUAL(apiVersionsMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        auto handshakeMsg = client.SaslHandshake("PLAIN");
        UNIT_ASSERT_VALUES_EQUAL(handshakeMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        auto response = client.SaslPlainAuthenticate("אouruser@/Root", "ourUserPassword");

        UNIT_ASSERT_VALUES_UNEQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::SASL_AUTHENTICATION_FAILED));

        UNIT_ASSERT(response->ErrorMessage.has_value());
        UNIT_ASSERT_VALUES_EQUAL(*response->ErrorMessage, "Authentication failure. Unsupported characters in the authentication identity");
    }

    // Test PLAIN message with incorrect tokens count
    Y_UNIT_TEST(IncorrectTokensCount) {
        TInsecureTestServer testServer("2");
        TKafkaTestClient client(testServer.Port);

        auto apiVersionsMsg = client.ApiVersions();
        UNIT_ASSERT_VALUES_EQUAL(apiVersionsMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        auto handshakeMsg = client.SaslHandshake("PLAIN");
        UNIT_ASSERT_VALUES_EQUAL(handshakeMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        TStringBuilder username;
        username << "ouruser" << '\0' << "@/Root";
        auto response = client.SaslPlainAuthenticate(username, "ourUserPassword");

        UNIT_ASSERT_VALUES_UNEQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::SASL_AUTHENTICATION_FAILED));

        UNIT_ASSERT(response->ErrorMessage.has_value());
        UNIT_ASSERT_VALUES_EQUAL(*response->ErrorMessage, "Authentication failure. Invalid SASL/PLAIN request: expected 3 tokens, got 4");
    }
}

Y_UNIT_TEST_SUITE(KafkaScramFirstMessage) {

    // Test successful first SCRAM message with valid user
    Y_UNIT_TEST(FirstMsgValidUser) {
        TInsecureTestServer testServer("2");
        TKafkaTestClient client(testServer.Port);

        auto apiVersionsMsg = client.ApiVersions();
        UNIT_ASSERT_VALUES_EQUAL(apiVersionsMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        auto handshakeMsg = client.SaslHandshake("SCRAM-SHA-256");
        UNIT_ASSERT_VALUES_EQUAL(handshakeMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(handshakeMsg->Mechanisms.size(), 2u);

        TString randomBytes;
        randomBytes.reserve(16);
        for (size_t i = 0; i < 16; ++i) {
            randomBytes += static_cast<char>(RandomNumber<ui8>());
        }
        TString clientNonce = Base64Encode(randomBytes);

        auto response = client.SaslScramAuthenticateFirstMsg("ouruser", clientNonce);

        UNIT_ASSERT_VALUES_EQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT(!response->ErrorMessage.has_value() || response->ErrorMessage->empty());
        UNIT_ASSERT(response->AuthBytes.has_value());
        UNIT_ASSERT_GT(response->AuthBytes->size(), 0);

        const auto& authBytes = response->AuthBytes.value();
        std::string serverFirstMessage(authBytes.data(), authBytes.size());
        NLogin::NSasl::TFirstServerMsg parsedServerMsg;
        auto parseResult = NLogin::NSasl::ParseFirstServerMsg(serverFirstMessage, parsedServerMsg);
        UNIT_ASSERT_C(parseResult == NLogin::NSasl::EParseMsgReturnCodes::Success, "Failed to parse server first message");
        UNIT_ASSERT_GT(parsedServerMsg.IterationsCount, 0);
        UNIT_ASSERT(!parsedServerMsg.Salt.empty());
        UNIT_ASSERT(!parsedServerMsg.Nonce.empty());
    }

    // Test first SCRAM message with non-existent user
    Y_UNIT_TEST_TWIN(FirstMsgNonExistentUser, HideAuthenticationFailureReasons) {
        TInsecureTestServer testServer({ .KafkaApiMode = "2", .HideAuthenticationFailureReasons = HideAuthenticationFailureReasons});
        TKafkaTestClient client(testServer.Port);

        auto apiVersionsMsg = client.ApiVersions();
        UNIT_ASSERT_VALUES_EQUAL(apiVersionsMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        auto handshakeMsg = client.SaslHandshake("SCRAM-SHA-256");
        UNIT_ASSERT_VALUES_EQUAL(handshakeMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        TString randomBytes;
        randomBytes.reserve(16);
        for (size_t i = 0; i < 16; ++i) {
            randomBytes += static_cast<char>(RandomNumber<ui8>());
        }
        TString clientNonce = Base64Encode(randomBytes);

        auto response = client.SaslScramAuthenticateFirstMsg("nonexistentuser", clientNonce);

        UNIT_ASSERT_VALUES_UNEQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::SASL_AUTHENTICATION_FAILED));

        UNIT_ASSERT(response->ErrorMessage.has_value());
        if (HideAuthenticationFailureReasons) {
            UNIT_ASSERT_VALUES_EQUAL(*response->ErrorMessage, "Authentication failure.");
        } else {
            UNIT_ASSERT_VALUES_EQUAL(*response->ErrorMessage, "Authentication failure. Cannot find user 'nonexistentuser'");
        }

        UNIT_ASSERT(response->AuthBytes.has_value());
        std::string errorMessage(response->AuthBytes->data(), response->AuthBytes->size());
        NLogin::NSasl::TFinalServerMsg errorMsg;
        auto parseErrorResult = NLogin::NSasl::ParseFinalServerMsg(errorMessage, errorMsg);
        UNIT_ASSERT_C(parseErrorResult == NLogin::NSasl::EParseMsgReturnCodes::Success, "Failed to parse error message");
        UNIT_ASSERT_C(!errorMsg.Error.empty(), "Error field should not be empty");

        if (HideAuthenticationFailureReasons) {
            UNIT_ASSERT_STRING_CONTAINS(errorMsg.Error, "other-error");
        } else {
            UNIT_ASSERT_STRING_CONTAINS(errorMsg.Error, "unknown-user");
        }
    }

    // Test first SCRAM message with empty username
    Y_UNIT_TEST(FirstMsgEmptyUsername) {
        TInsecureTestServer testServer("2");
        TKafkaTestClient client(testServer.Port);

        auto apiVersionsMsg = client.ApiVersions();
        UNIT_ASSERT_VALUES_EQUAL(apiVersionsMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        auto handshakeMsg = client.SaslHandshake("SCRAM-SHA-256");
        UNIT_ASSERT_VALUES_EQUAL(handshakeMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        TString randomBytes;
        randomBytes.reserve(16);
        for (size_t i = 0; i < 16; ++i) {
            randomBytes += static_cast<char>(RandomNumber<ui8>());
        }
        TString clientNonce = Base64Encode(randomBytes);

        auto response = client.SaslScramAuthenticateFirstMsg("", clientNonce);

        UNIT_ASSERT_VALUES_UNEQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::SASL_AUTHENTICATION_FAILED));

        UNIT_ASSERT(response->ErrorMessage.has_value());
        UNIT_ASSERT_VALUES_EQUAL(*response->ErrorMessage, "Authentication failure. Malformed SASL SCRAM first client message");

        // Check error message
        UNIT_ASSERT(response->AuthBytes.has_value());
        std::string errorMessage(response->AuthBytes->data(), response->AuthBytes->size());
        NLogin::NSasl::TFinalServerMsg errorMsg;
        auto parseErrorResult = NLogin::NSasl::ParseFinalServerMsg(errorMessage, errorMsg);
        UNIT_ASSERT_C(parseErrorResult == NLogin::NSasl::EParseMsgReturnCodes::Success, "Failed to parse error message");
        UNIT_ASSERT_C(!errorMsg.Error.empty(), "Error field should not be empty");
        UNIT_ASSERT_VALUES_EQUAL(errorMsg.Error, "other-error");
    }

    // Test first SCRAM message with different nonce lengths
    Y_UNIT_TEST(FirstMsgDifferentNonceLengths) {
        TInsecureTestServer testServer("2");

        // Test with short nonce (8 bytes)
        {
            TKafkaTestClient client(testServer.Port);

            auto apiVersionsMsg = client.ApiVersions();
            UNIT_ASSERT_VALUES_EQUAL(apiVersionsMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

            auto handshakeMsg = client.SaslHandshake("SCRAM-SHA-256");
            UNIT_ASSERT_VALUES_EQUAL(handshakeMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

            TString randomBytes;
            randomBytes.reserve(8);
            for (size_t i = 0; i < 8; ++i) {
                randomBytes += static_cast<char>(RandomNumber<ui8>());
            }
            TString clientNonce = Base64Encode(randomBytes);

            auto response = client.SaslScramAuthenticateFirstMsg("ouruser", clientNonce);
            UNIT_ASSERT_VALUES_EQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
            UNIT_ASSERT(!response->ErrorMessage.has_value() || response->ErrorMessage->empty());
            UNIT_ASSERT(response->AuthBytes.has_value());
        }

        // Test with long nonce (32 bytes)
        {
            TKafkaTestClient client(testServer.Port);

            auto apiVersionsMsg = client.ApiVersions();
            UNIT_ASSERT_VALUES_EQUAL(apiVersionsMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

            auto handshakeMsg = client.SaslHandshake("SCRAM-SHA-256");
            UNIT_ASSERT_VALUES_EQUAL(handshakeMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

            TString randomBytes;
            randomBytes.reserve(32);
            for (size_t i = 0; i < 32; ++i) {
                randomBytes += static_cast<char>(RandomNumber<ui8>());
            }
            TString clientNonce = Base64Encode(randomBytes);

            auto response = client.SaslScramAuthenticateFirstMsg("ouruser", clientNonce);
            UNIT_ASSERT_VALUES_EQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
            UNIT_ASSERT(!response->ErrorMessage.has_value() || response->ErrorMessage->empty());
            UNIT_ASSERT(response->AuthBytes.has_value());
        }
    }

    // Test first SCRAM message with non-printable characters in nonce (not base64-encoded)
    Y_UNIT_TEST(FirstMsgNonPrintableNonce) {
        TInsecureTestServer testServer("2");
        TKafkaTestClient client(testServer.Port);

        auto apiVersionsMsg = client.ApiVersions();
        UNIT_ASSERT_VALUES_EQUAL(apiVersionsMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        auto handshakeMsg = client.SaslHandshake("SCRAM-SHA-256");
        UNIT_ASSERT_VALUES_EQUAL(handshakeMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        TString clientNonce;
        clientNonce.reserve(16);
        for (size_t i = 0; i < 16; ++i) {
            // Include control characters (0x00-0x1F)
            clientNonce += static_cast<char>(i % 32);
        }

        auto response = client.SaslScramAuthenticateFirstMsg("ouruser", clientNonce);

        UNIT_ASSERT_VALUES_UNEQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(response->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::SASL_AUTHENTICATION_FAILED));

        UNIT_ASSERT(response->ErrorMessage.has_value());
        UNIT_ASSERT_VALUES_EQUAL(*response->ErrorMessage, "Authentication failure. Malformed SASL SCRAM first client message");

        UNIT_ASSERT(response->AuthBytes.has_value());
        std::string errorMessage(response->AuthBytes->data(), response->AuthBytes->size());
        NLogin::NSasl::TFinalServerMsg errorMsg;
        auto parseErrorResult = NLogin::NSasl::ParseFinalServerMsg(errorMessage, errorMsg);
        UNIT_ASSERT_C(parseErrorResult == NLogin::NSasl::EParseMsgReturnCodes::Success, "Failed to parse error message");
        UNIT_ASSERT_C(!errorMsg.Error.empty(), "Error field should not be empty");
        UNIT_ASSERT_VALUES_EQUAL(errorMsg.Error, "other-error");
    }
} // Y_UNIT_TEST_SUITE(KafkaScramFirstMessage)

Y_UNIT_TEST_SUITE(KafkaScramFinalMessage) {
    // Helper function to perform first message exchange and return parsed server response
    struct TFirstMessageResult {
        TString ServerNonce;
        TString Salt;
        ui32 IterationsCount;
        TString ClientFirstMessageBare;
        TString ServerFirstMessage;
        TString AuthMessage;
    };

    TFirstMessageResult PerformFirstMessage(TKafkaTestClient& client, const TString& userName, const TString& /* userPassword */) {
        auto apiVersionsMsg = client.ApiVersions();
        UNIT_ASSERT_VALUES_EQUAL(apiVersionsMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        auto handshakeMsg = client.SaslHandshake("SCRAM-SHA-256");
        UNIT_ASSERT_VALUES_EQUAL(handshakeMsg->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        TString randomBytes;
        randomBytes.reserve(16);
        for (size_t i = 0; i < 16; ++i) {
            randomBytes += static_cast<char>(RandomNumber<ui8>());
        }
        TString clientNonce = Base64Encode(randomBytes);

        TString clientFirstMessageBare = TStringBuilder() << "n=" << userName << ",r=" << clientNonce;

        auto response1 = client.SaslScramAuthenticateFirstMsg(userName, clientNonce);
        UNIT_ASSERT_VALUES_EQUAL(response1->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));

        UNIT_ASSERT(response1->AuthBytes.has_value());
        const auto& authBytes1 = response1->AuthBytes.value();
        std::string serverFirstMessage(authBytes1.data(), authBytes1.size());

        NLogin::NSasl::TFirstServerMsg parsedServerMsg;
        auto parseResult = NLogin::NSasl::ParseFirstServerMsg(serverFirstMessage, parsedServerMsg);
        UNIT_ASSERT_C(parseResult == NLogin::NSasl::EParseMsgReturnCodes::Success, "Failed to parse server first message");

        // Decode salt from base64
        TString decodedSalt = Base64StrictDecode(parsedServerMsg.Salt);

        // Build client final message without proof
        TString gs2Header = "n,,";
        TString channelBinding = Base64Encode(gs2Header);
        TString clientFinalMessageWithoutProof = TStringBuilder() << "c=" << channelBinding << ",r=" << parsedServerMsg.Nonce;

        // Compute auth message
        TString authMessage = clientFirstMessageBare + "," + serverFirstMessage + "," + clientFinalMessageWithoutProof;

        TFirstMessageResult result;
        result.ServerNonce = TString(parsedServerMsg.Nonce);
        result.Salt = parsedServerMsg.Salt;
        result.IterationsCount = parsedServerMsg.IterationsCount;
        result.ClientFirstMessageBare = clientFirstMessageBare;
        result.ServerFirstMessage = TString(serverFirstMessage);
        result.AuthMessage = authMessage;

        return result;
    }

    Y_UNIT_TEST_TWIN(FinalMsgCorrectCredentials, TicketTimeout) {
        auto audit = std::make_shared<TLoginAudit>();
        TInsecureTestServer testServer(TTestServerSettings{
            .KafkaApiMode = "2",
            .LoggerInitializer = CreateLoginAuditLogger(audit),
        });
        if (TicketTimeout) {
            auto* runtime = testServer.KikimrServer->GetRuntime();
            runtime->RegisterService(NKikimr::MakeTicketParserID(), runtime->Register(new TDelayedTicketParser()));
        }
        TKafkaTestClient client(testServer.Port);
        client.SetSocketTimeout(10);

        TString userName = "ouruser";
        TString userPassword = "ourUserPassword";

        auto firstMsgResult = PerformFirstMessage(client, userName, userPassword);

        TString decodedSalt = Base64StrictDecode(firstMsgResult.Salt);

        std::string clientProof;
        std::string errorText;
        bool success = NLogin::NSasl::ComputeClientProof(
            "SCRAM-SHA-256",
            std::string(userPassword.data(), userPassword.size()),
            std::string(decodedSalt.data(), decodedSalt.size()),
            firstMsgResult.IterationsCount,
            std::string(firstMsgResult.AuthMessage.data(), firstMsgResult.AuthMessage.size()),
            clientProof,
            errorText
        );
        UNIT_ASSERT_C(success, TString(errorText));

        TString encodedClientProof = Base64Encode(clientProof);

        auto response2 = client.SaslScramAuthenticateFinalMsg(firstMsgResult.ServerNonce, encodedClientProof);
        if (TicketTimeout) {
            UNIT_ASSERT_VALUES_EQUAL(response2->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::SASL_AUTHENTICATION_FAILED));
            UNIT_ASSERT(response2->AuthBytes.has_value());
            const auto& bytes = *response2->AuthBytes;
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(reinterpret_cast<const char*>(bytes.data()), bytes.size()), "e=other-error");
            const auto line = audit->WaitForLine();
            UNIT_ASSERT_STRING_CONTAINS(line, "subject={none},");
            UNIT_ASSERT_STRING_CONTAINS(line, "status=ERROR,");
            UNIT_ASSERT_STRING_CONTAINS(line, "detailed_status=TIMEOUT,");
            UNIT_ASSERT_STRING_CONTAINS(line, "reason=Login timeout,");
            UNIT_ASSERT_VALUES_EQUAL(audit->Count.load(), 1);
            return;
        }
        UNIT_ASSERT_VALUES_EQUAL(response2->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT(!response2->ErrorMessage.has_value() || response2->ErrorMessage->empty());
        UNIT_ASSERT(response2->AuthBytes.has_value());
        UNIT_ASSERT_STRING_CONTAINS(audit->WaitForLine(), "subject=ouruser,");

        const auto& authBytes2 = response2->AuthBytes.value();
        std::string serverFinalMessage(reinterpret_cast<const char*>(authBytes2.data()), authBytes2.size());

        NLogin::NSasl::TFinalServerMsg parsedFinalServerMsg;
        auto parseFinalResult = NLogin::NSasl::ParseFinalServerMsg(serverFinalMessage, parsedFinalServerMsg);
        UNIT_ASSERT_C(parseFinalResult == NLogin::NSasl::EParseMsgReturnCodes::Success,
                      "Failed to parse server final message: " + serverFinalMessage);

        UNIT_ASSERT_C(parsedFinalServerMsg.Error.empty(), "Server returned error: " + parsedFinalServerMsg.Error);
        UNIT_ASSERT_C(!parsedFinalServerMsg.ServerSignature.empty(), "Server signature is empty");

        std::string serverKey;
        std::string errorText2;
        bool success2 = NLogin::NSasl::ComputeServerKey(
            "SCRAM-SHA-256",
            std::string(userPassword.data(), userPassword.size()),
            std::string(decodedSalt.data(), decodedSalt.size()),
            firstMsgResult.IterationsCount,
            serverKey,
            errorText2
        );
        UNIT_ASSERT_C(success2, TString(errorText2));

        std::string expectedServerSignature;
        success2 = NLogin::NSasl::ComputeServerSignature(
            "SCRAM-SHA-256",
            serverKey,
            std::string(firstMsgResult.AuthMessage.data(), firstMsgResult.AuthMessage.size()),
            expectedServerSignature,
            errorText2
        );
        UNIT_ASSERT_C(success2, TString(errorText2));

        TString decodedServerSignature = Base64StrictDecode(parsedFinalServerMsg.ServerSignature);

        UNIT_ASSERT_VALUES_EQUAL_C(
            TString(expectedServerSignature.data(), expectedServerSignature.size()),
            decodedServerSignature,
            "Server signature verification failed"
        );
    }

    // Test final SCRAM message with incorrect client proof
    Y_UNIT_TEST_TWIN(FinalMsgIncorrectProof, HideAuthenticationFailureReasons) {
        auto audit = std::make_shared<TLoginAudit>();
        TInsecureTestServer testServer(TTestServerSettings{
            .KafkaApiMode = "2",
            .HideAuthenticationFailureReasons = HideAuthenticationFailureReasons,
            .LoggerInitializer = CreateLoginAuditLogger(audit),
        });
        TKafkaTestClient client(testServer.Port);

        TString userName = "ouruser";
        TString userPassword = "ourUserPassword";

        auto firstMsgResult = PerformFirstMessage(client, userName, userPassword);

        TString randomBytes;
        randomBytes.reserve(32);
        for (size_t i = 0; i < 32; ++i) {
            randomBytes += static_cast<char>(RandomNumber<ui8>());
        }
        TString incorrectProof = Base64Encode(randomBytes);

        auto response2 = client.SaslScramAuthenticateFinalMsg(firstMsgResult.ServerNonce, incorrectProof);

        UNIT_ASSERT_VALUES_UNEQUAL(response2->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(response2->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::SASL_AUTHENTICATION_FAILED));

        UNIT_ASSERT_STRING_CONTAINS(audit->WaitForLine(), "subject={none},");

        UNIT_ASSERT(response2->ErrorMessage.has_value());
        if (HideAuthenticationFailureReasons) {
            UNIT_ASSERT_VALUES_EQUAL(*response2->ErrorMessage, "Authentication failure.");
        } else {
            UNIT_ASSERT_VALUES_EQUAL(*response2->ErrorMessage, "Authentication failure. Invalid password");
        }

        UNIT_ASSERT(response2->AuthBytes.has_value());
        std::string errorMessage(response2->AuthBytes->data(), response2->AuthBytes->size());
        NLogin::NSasl::TFinalServerMsg errorMsg;
        auto parseErrorResult = NLogin::NSasl::ParseFinalServerMsg(errorMessage, errorMsg);
        UNIT_ASSERT_C(parseErrorResult == NLogin::NSasl::EParseMsgReturnCodes::Success, "Failed to parse error message");
        UNIT_ASSERT_C(!errorMsg.Error.empty(), "Error field should not be empty");

        if (HideAuthenticationFailureReasons) {
            UNIT_ASSERT_STRING_CONTAINS(errorMsg.Error, "other-error");
        } else {
            UNIT_ASSERT_STRING_CONTAINS(errorMsg.Error, "invalid-proof");
        }
    }

    // Test final SCRAM message with wrong nonce
    Y_UNIT_TEST(FinalMsgWrongNonce) {
        TInsecureTestServer testServer("2");
        TKafkaTestClient client(testServer.Port);

        TString userName = "ouruser";
        TString userPassword = "ourUserPassword";

        auto firstMsgResult = PerformFirstMessage(client, userName, userPassword);

        TString decodedSalt = Base64StrictDecode(firstMsgResult.Salt);

        TString wrongNonce = "wrongNonce123456";
        TString gs2Header = "n,,";
        TString channelBinding = Base64Encode(gs2Header);
        TString clientFinalMessageWithoutProof = TStringBuilder() << "c=" << channelBinding << ",r=" << wrongNonce;

        TString authMessage = firstMsgResult.ClientFirstMessageBare + "," + firstMsgResult.ServerFirstMessage + "," + clientFinalMessageWithoutProof;

        std::string clientProof;
        std::string errorText;
        bool success = NLogin::NSasl::ComputeClientProof(
            "SCRAM-SHA-256",
            std::string(userPassword.data(), userPassword.size()),
            std::string(decodedSalt.data(), decodedSalt.size()),
            firstMsgResult.IterationsCount,
            std::string(authMessage.data(), authMessage.size()),
            clientProof,
            errorText
        );
        UNIT_ASSERT_C(success, TString(errorText));

        TString encodedClientProof = Base64Encode(clientProof);

        auto response2 = client.SaslScramAuthenticateFinalMsg(wrongNonce, encodedClientProof);

        UNIT_ASSERT_VALUES_UNEQUAL(response2->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(response2->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::SASL_AUTHENTICATION_FAILED));

        UNIT_ASSERT(response2->ErrorMessage.has_value());
        UNIT_ASSERT_VALUES_EQUAL(*response2->ErrorMessage, "Authentication failure. Nonces don't match");

        UNIT_ASSERT(response2->AuthBytes.has_value());
        std::string errorMessage(response2->AuthBytes->data(), response2->AuthBytes->size());
        NLogin::NSasl::TFinalServerMsg errorMsg;
        auto parseErrorResult = NLogin::NSasl::ParseFinalServerMsg(errorMessage, errorMsg);
        UNIT_ASSERT_C(parseErrorResult == NLogin::NSasl::EParseMsgReturnCodes::Success, "Failed to parse error message");
        UNIT_ASSERT_C(!errorMsg.Error.empty(), "Error field should not be empty");
        UNIT_ASSERT_VALUES_EQUAL(errorMsg.Error, "other-error");
    }

    // Test final SCRAM message with empty proof
    Y_UNIT_TEST(FinalMsgEmptyProof) {
        TInsecureTestServer testServer("2");
        TKafkaTestClient client(testServer.Port);

        TString userName = "ouruser";
        TString userPassword = "ourUserPassword";

        auto firstMsgResult = PerformFirstMessage(client, userName, userPassword);

        auto response2 = client.SaslScramAuthenticateFinalMsg(firstMsgResult.ServerNonce, "");

        UNIT_ASSERT_VALUES_UNEQUAL(response2->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(response2->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::SASL_AUTHENTICATION_FAILED));

        UNIT_ASSERT(response2->ErrorMessage.has_value());
        UNIT_ASSERT_VALUES_EQUAL(*response2->ErrorMessage, "Authentication failure. Malformed SASL SCRAM final client message");

        UNIT_ASSERT(response2->AuthBytes.has_value());
        std::string errorMessage(response2->AuthBytes->data(), response2->AuthBytes->size());
        NLogin::NSasl::TFinalServerMsg errorMsg;
        auto parseErrorResult = NLogin::NSasl::ParseFinalServerMsg(errorMessage, errorMsg);
        UNIT_ASSERT_C(parseErrorResult == NLogin::NSasl::EParseMsgReturnCodes::Success, "Failed to parse error message");
        UNIT_ASSERT_C(!errorMsg.Error.empty(), "Error field should not be empty");
        UNIT_ASSERT_VALUES_EQUAL(errorMsg.Error, "other-error");
    }

    // Test final SCRAM message with malformed proof (not base64)
    Y_UNIT_TEST(FinalMsgMalformedProof) {
        TInsecureTestServer testServer("2");
        TKafkaTestClient client(testServer.Port);

        TString userName = "ouruser";
        TString userPassword = "ourUserPassword";

        auto firstMsgResult = PerformFirstMessage(client, userName, userPassword);

        TString malformedProof = "this-is-not-valid-base64!!!";

        auto response2 = client.SaslScramAuthenticateFinalMsg(firstMsgResult.ServerNonce, malformedProof);

        // Server should return error for malformed proof
        UNIT_ASSERT_VALUES_UNEQUAL(response2->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(response2->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::SASL_AUTHENTICATION_FAILED));

        // Check ErrorMessage field
        UNIT_ASSERT(response2->ErrorMessage.has_value());
        UNIT_ASSERT_VALUES_EQUAL(*response2->ErrorMessage, "Authentication failure. Malformed SASL SCRAM final client message");

        // Check error message
        UNIT_ASSERT(response2->AuthBytes.has_value());
        std::string errorMessage(response2->AuthBytes->data(), response2->AuthBytes->size());
        NLogin::NSasl::TFinalServerMsg errorMsg;
        auto parseErrorResult = NLogin::NSasl::ParseFinalServerMsg(errorMessage, errorMsg);
        UNIT_ASSERT_C(parseErrorResult == NLogin::NSasl::EParseMsgReturnCodes::Success, "Failed to parse error message");
        UNIT_ASSERT_C(!errorMsg.Error.empty(), "Error field should not be empty");
        UNIT_ASSERT_VALUES_EQUAL(errorMsg.Error, "invalid-encoding");
    }

    // Test final SCRAM message with proof computed using wrong password
    Y_UNIT_TEST_TWIN(FinalMsgWrongPassword, HideAuthenticationFailureReasons) {
        TInsecureTestServer testServer({ .KafkaApiMode = "2", .HideAuthenticationFailureReasons = HideAuthenticationFailureReasons});
        TKafkaTestClient client(testServer.Port);

        TString userName = "ouruser";
        TString correctPassword = "ourUserPassword";
        TString wrongPassword = "wrongPassword123";

        auto firstMsgResult = PerformFirstMessage(client, userName, correctPassword);

        // Decode salt from base64
        TString decodedSalt = Base64StrictDecode(firstMsgResult.Salt);

        // Compute client proof with WRONG password
        std::string clientProof;
        std::string errorText;
        bool success = NLogin::NSasl::ComputeClientProof(
            "SCRAM-SHA-256",
            std::string(wrongPassword.data(), wrongPassword.size()),
            std::string(decodedSalt.data(), decodedSalt.size()),
            firstMsgResult.IterationsCount,
            std::string(firstMsgResult.AuthMessage.data(), firstMsgResult.AuthMessage.size()),
            clientProof,
            errorText
        );
        UNIT_ASSERT_C(success, TString(errorText));

        TString encodedClientProof = Base64Encode(clientProof);

        auto response2 = client.SaslScramAuthenticateFinalMsg(firstMsgResult.ServerNonce, encodedClientProof);

        UNIT_ASSERT_VALUES_UNEQUAL(response2->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::NONE_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(response2->ErrorCode, static_cast<TKafkaInt16>(EKafkaErrors::SASL_AUTHENTICATION_FAILED));

        UNIT_ASSERT(response2->ErrorMessage.has_value());
        if (HideAuthenticationFailureReasons) {
            UNIT_ASSERT_VALUES_EQUAL(*response2->ErrorMessage, "Authentication failure.");
        } else {
            UNIT_ASSERT_VALUES_EQUAL(*response2->ErrorMessage, "Authentication failure. Invalid password");
        }

        UNIT_ASSERT(response2->AuthBytes.has_value());
        std::string errorMessage(response2->AuthBytes->data(), response2->AuthBytes->size());
        NLogin::NSasl::TFinalServerMsg errorMsg;
        auto parseErrorResult = NLogin::NSasl::ParseFinalServerMsg(errorMessage, errorMsg);
        UNIT_ASSERT_C(parseErrorResult == NLogin::NSasl::EParseMsgReturnCodes::Success, "Failed to parse error message");
        UNIT_ASSERT_C(!errorMsg.Error.empty(), "Error field should not be empty");

        if (HideAuthenticationFailureReasons) {
            UNIT_ASSERT_STRING_CONTAINS(errorMsg.Error, "other-error");
        } else {
            UNIT_ASSERT_STRING_CONTAINS(errorMsg.Error, "invalid-proof");
        }
    }
} // Y_UNIT_TEST_SUITE(KafkaScramFinalMessage)
