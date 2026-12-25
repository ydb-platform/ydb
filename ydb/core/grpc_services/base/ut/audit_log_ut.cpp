#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/testlib/grpc_request/grpc_request.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/library/ydb_issue/proto/issue_id.pb.h>
#include <ydb/public/api/protos/ydb_scheme.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <yql/essentials/public/issue/protos/issue_id.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NGRpcService {

template <>
void FillYdbStatus(Ydb::Table::ReadTableResponse& response, const NYql::TIssues& issues, Ydb::StatusIds::StatusCode status) {
    response.set_status(status);
    NYql::IssuesToMessage(issues, response.mutable_issues());
}

namespace {

using TOperationRequest = TGrpcRequestOperationCall<Ydb::Scheme::MakeDirectoryRequest, Ydb::Scheme::MakeDirectoryResponse>;
using TStreamRequest = TGrpcRequestNoOperationCall<Ydb::Table::ReadTableRequest, Ydb::Table::ReadTableResponse>;

template <typename TRpc>
class TTestContext : public NLocalGrpc::TContextBase {
    using TResponse = typename TRpc::TResponse;
    using TBase = NLocalGrpc::TContextBase;
    using TLocalContext = NRpcService::TLocalRpcCtx<TRpc, std::function<void(const TResponse&)>>;
public:
    explicit TTestContext(bool stream = false)
        : TBase(std::make_shared<TLocalContext>(typename TRpc::TRequest{}, [](const TResponse&) {},
            typename TLocalContext::TSettings{}))
        , Stream(stream)
    {}

    const NProtoBuf::Message* GetRequest() const override {
        return &Request;
    }

    TString GetRpcMethodName() const override {
        return {};
    }

    bool IsStreamCall() const override {
        return Stream;
    }

    void ReplyWithYdbStatus(Ydb::StatusIds::StatusCode) override {
    }

    void Reply(NProtoBuf::Message*, ui32) override {
    }

    void Reply(grpc::ByteBuffer* data, ui32 status, EStreamCtrl flag) override {
        grpc::Slice slice;
        UNIT_ASSERT(data->DumpToSingleSlice(&slice).ok());
        SerializedReply.assign(reinterpret_cast<const char*>(slice.begin()), slice.size());
        ReplyStatus = status;
        ReplyFlag = flag;
    }

    TString SerializedReply;
    ui32 ReplyStatus = 0;
    EStreamCtrl ReplyFlag = EStreamCtrl::CONT;

private:
    typename TRpc::TRequest Request;
    bool Stream;
};

using TBiStreamRequest = TGRpcRequestBiStreamWrapper<TRpcServices::EvGrpcRuntimeRequest,
    Ydb::Table::ReadTableRequest, Ydb::Table::ReadTableResponse>;

using TTestBiStreamContext = Tests::NGrpc::TBiStreamContext<TBiStreamRequest::TRequest, TBiStreamRequest::TResponse>;

Ydb::Table::ReadTableResponse MakeStreamError() {
    Ydb::Table::ReadTableResponse response;
    response.set_status(Ydb::StatusIds::SCHEME_ERROR);
    auto* issue = response.add_issues();
    issue->set_severity(NYql::TSeverityIds::S_ERROR);
    issue->set_issue_code(NYql::TIssuesIds::KIKIMR_SCHEME_ERROR);
    return response;
}

struct TAuditCapture {
    TAuditLogParts Parts;
    ui32 Count = 0;

    template <typename TRequest>
    void Attach(TRequest& request) {
        request.SetAuditLogHook([this](ui32, const TAuditLogParts& parts) {
            Parts = parts;
            ++Count;
        });
    }

    const TString& Reason() const {
        UNIT_ASSERT(Parts.contains("reason"));
        return Parts.at("reason");
    }
};

} // namespace

Y_UNIT_TEST_SUITE(GrpcCompletionAudit) {
    Y_UNIT_TEST(OperationResponsePreservesIssueCode) {
        auto ctx = MakeIntrusive<TTestContext<TOperationRequest>>();
        TOperationRequest request(ctx.Get(), [](std::unique_ptr<IRequestOpCtx>, const IFacilityProvider&) {});
        TAuditCapture audit;
        audit.Attach(request);
        Ydb::Operations::Operation operation;
        operation.set_ready(true);
        operation.set_status(Ydb::StatusIds::SCHEME_ERROR);
        auto* issue = operation.add_issues();
        issue->set_severity(NYql::TSeverityIds::S_ERROR);
        issue->set_issue_code(NKikimrIssues::TIssuesIds::PATH_NOT_EXIST);
        request.SendOperation(operation);
        UNIT_ASSERT_VALUES_EQUAL(audit.Count, 1);
        UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "PATH_NOT_EXIST");
    }

    Y_UNIT_TEST(IssueManagerPreservesIssueCode) {
        auto ctx = MakeIntrusive<TTestContext<TOperationRequest>>();
        TOperationRequest request(ctx.Get(), [](std::unique_ptr<IRequestOpCtx>, const IFacilityProvider&) {});
        TAuditCapture audit;
        audit.Attach(request);
        NYql::TIssue issue("Database is unavailable");
        issue.SetCode(NKikimrIssues::TIssuesIds::YDB_DB_NOT_READY, NYql::TSeverityIds::S_ERROR);
        request.RaiseIssue(issue);
        request.ReplyWithYdbStatus(Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "YDB_DB_NOT_READY");
    }

    Y_UNIT_TEST(QuerySkipsExecutionContextAndReportsPreconditionFailure) {
        using TQuery = TGrpcRequestOperationCall<Ydb::Table::ExecuteDataQueryRequest, Ydb::Table::ExecuteDataQueryResponse>;
        auto ctx = MakeIntrusive<TTestContext<TQuery>>();
        TQuery request(ctx.Get(), [](std::unique_ptr<IRequestOpCtx>, const IFacilityProvider&) {});
        TAuditCapture audit;
        audit.Attach(request);
        Ydb::Operations::Operation operation;
        operation.set_ready(true);
        operation.set_status(Ydb::StatusIds::PRECONDITION_FAILED);
        auto* issue = operation.add_issues();
        issue->set_severity(NYql::TSeverityIds::S_ERROR);
        issue->set_issue_code(NYql::TIssuesIds::CORE_EXEC);
        auto* cause = issue->add_issues();
        cause->set_severity(NYql::TSeverityIds::S_ERROR);
        cause->set_issue_code(NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED);
        cause->set_message("Ensure failed: private parameter");
        request.SendOperation(operation);
        UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "KIKIMR_PRECONDITION_FAILED");
    }

    Y_UNIT_TEST_TWIN(ReasonFallsBackToNumericCodeOrStatus, HasCode) {
        NYql::TIssue issue("private row value, subject=forged\\name\r\n");
        if (HasCode) {
            issue.SetCode(987654, NYql::TSeverityIds::S_ERROR);
        }
        NYql::TIssueManager manager;
        manager.RaiseIssue(issue);
        TAuditLogParts parts;
        TAuditIssue{}.AddReason(parts, Ydb::StatusIds::GENERIC_ERROR, manager);
        UNIT_ASSERT_VALUES_EQUAL(parts.at("reason"), HasCode ? "Issue 987654" : "GENERIC_ERROR");
    }

    Y_UNIT_TEST(ErrorWithoutIssuesUsesStatus) {
        auto ctx = MakeIntrusive<TTestContext<TOperationRequest>>();
        TOperationRequest request(ctx.Get(), [](std::unique_ptr<IRequestOpCtx>, const IFacilityProvider&) {});
        TAuditCapture audit;
        audit.Attach(request);
        request.ReplyWithYdbStatus(Ydb::StatusIds::OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "OVERLOADED");
    }

    Y_UNIT_TEST(SendStreamResponseCapturesIssueBeforeSerialization) {
        for (const auto flag : {IRequestCtx::EStreamCtrl::CONT, IRequestCtx::EStreamCtrl::FINISH}) {
            auto ctx = MakeIntrusive<TTestContext<TStreamRequest>>(true);
            TStreamRequest request(ctx.Get(), [](std::unique_ptr<IRequestNoOpCtx>, const IFacilityProvider&) {});
            TAuditCapture audit;
            audit.Attach(request);
            const auto response = MakeStreamError();
            request.SendStreamResponse(response, flag);
            UNIT_ASSERT_VALUES_EQUAL(ctx->SerializedReply, response.SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(ctx->ReplyStatus, static_cast<ui32>(response.status()));
            UNIT_ASSERT(ctx->ReplyFlag == flag);
            UNIT_ASSERT_VALUES_EQUAL(audit.Count, flag == IRequestCtx::EStreamCtrl::FINISH ? 1 : 0);
            request.FinishStream(response.status());
            UNIT_ASSERT_VALUES_EQUAL(audit.Count, 1);
            UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "KIKIMR_SCHEME_ERROR");
        }
    }

    Y_UNIT_TEST(ProtobufReplyDefersStreamAuditUntilFinishStream) {
        auto ctx = MakeIntrusive<TTestContext<TStreamRequest>>(true);
        TStreamRequest request(ctx.Get(), [](std::unique_ptr<IRequestNoOpCtx>, const IFacilityProvider&) {});
        TAuditCapture audit;
        audit.Attach(request);
        auto response = MakeStreamError();
        static_cast<IRequestCtx&>(request).Reply(&response, response.status());
        UNIT_ASSERT_VALUES_EQUAL(audit.Count, 0);
        request.FinishStream(response.status());
        UNIT_ASSERT_VALUES_EQUAL(audit.Count, 1);
        UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "KIKIMR_SCHEME_ERROR");
    }

    Y_UNIT_TEST_TWIN(SerializedUnaryCompletesWithoutFinishFlagAndUsesRaisedIssue, UseRope) {
        auto ctx = MakeIntrusive<TTestContext<TOperationRequest>>();
        TOperationRequest request(ctx.Get(), [](std::unique_ptr<IRequestOpCtx>, const IFacilityProvider&) {});
        TAuditCapture audit;
        audit.Attach(request);
        Ydb::Scheme::MakeDirectoryResponse response;
        auto* operation = response.mutable_operation();
        operation->set_ready(true);
        operation->set_status(Ydb::StatusIds::SCHEME_ERROR);
        NYql::TIssue issue("Parent directory does not exist");
        issue.SetCode(NKikimrIssues::TIssuesIds::PATH_NOT_EXIST, NYql::TSeverityIds::S_ERROR);
        request.RaiseIssue(issue);
        TString serialized;
        UNIT_ASSERT(response.SerializeToString(&serialized));
        if (UseRope) {
            request.SendSerializedResult(TRope(std::move(serialized)), operation->status());
        } else {
            request.SendSerializedResult(std::move(serialized), operation->status());
        }
        UNIT_ASSERT_VALUES_EQUAL(audit.Count, 1);
        UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "PATH_NOT_EXIST");
    }

    Y_UNIT_TEST(BiStreamWriteSavesIssueUntilFinish) {
        auto ctx = MakeIntrusive<TTestBiStreamContext>();
        TBiStreamRequest request(ctx);
        TAuditCapture audit;
        audit.Attach(request);

        request.Write(MakeStreamError());
        UNIT_ASSERT_VALUES_EQUAL(audit.Count, 0);
        request.Finish(Ydb::StatusIds::SCHEME_ERROR);
        UNIT_ASSERT_VALUES_EQUAL(audit.Count, 1);
        UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "KIKIMR_SCHEME_ERROR");
    }

    Y_UNIT_TEST_TWIN(BiStreamWriteAndFinishAuditsImmediately, WithOptions) {
        auto ctx = MakeIntrusive<TTestBiStreamContext>();
        TBiStreamRequest request(ctx);
        TAuditCapture audit;
        audit.Attach(request);

        if (WithOptions) {
            request.WriteAndFinish(MakeStreamError(), Ydb::StatusIds::SCHEME_ERROR, grpc::WriteOptions());
        } else {
            request.WriteAndFinish(MakeStreamError(), Ydb::StatusIds::SCHEME_ERROR);
        }
        UNIT_ASSERT_VALUES_EQUAL(audit.Count, 1);
        UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "KIKIMR_SCHEME_ERROR");
    }

    Y_UNIT_TEST(BiStreamAuthenticationFailureUsesStatus) {
        auto ctx = MakeIntrusive<TTestBiStreamContext>();
        TBiStreamRequest request(ctx);
        TAuditCapture audit;
        audit.Attach(request);
        request.ReplyUnauthenticated("Token has expired");
        UNIT_ASSERT_VALUES_EQUAL(audit.Count, 1);
        UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "UNAUTHORIZED");
        request.Finish(Ydb::StatusIds::UNAUTHORIZED);
        UNIT_ASSERT_VALUES_EQUAL(audit.Count, 1);
    }

    Y_UNIT_TEST(WarningDoesNotBecomeFailureReason) {
        Ydb::Table::ReadTableResponse response;
        auto* warning = response.add_issues();
        warning->set_severity(NYql::TSeverityIds::S_WARNING);
        warning->set_issue_code(NYql::TIssuesIds::CORE_LEGACY_RANK_FOR_NULLABLE_KEYS);
        TAuditIssue issue;
        issue.CaptureResponse(response);
        NYql::TIssueManager manager;
        TAuditLogParts parts;
        issue.AddReason(parts, Ydb::StatusIds::UNAVAILABLE, manager);
        UNIT_ASSERT_VALUES_EQUAL(parts.at("reason"), "UNAVAILABLE");
    }

    Y_UNIT_TEST_TWIN(ReasonFollowsKqpIssuePrecedence, FromResponse) {
        using namespace NYql;
        auto check = [](const TIssues& issues, Ydb::StatusIds::StatusCode status, TStringBuf expected) {
            TAuditIssue issue;
            TIssueManager manager;
            if constexpr (FromResponse) {
                Ydb::Table::ReadTableResponse response;
                IssuesToMessage(issues, response.mutable_issues());
                issue.CaptureResponse(response);
            } else {
                manager.RaiseIssues(issues);
            }
            TAuditLogParts parts;
            issue.AddReason(parts, status, manager);
            UNIT_ASSERT_VALUES_EQUAL_C(parts.at("reason"), expected, issues.ToString());
        };

        TIssue scheme("Scheme error");
        scheme.SetCode(TIssuesIds::KIKIMR_SCHEME_ERROR, TSeverityIds::S_ERROR);
        TIssue denied("Access denied");
        denied.SetCode(TIssuesIds::KIKIMR_ACCESS_DENIED, TSeverityIds::S_ERROR);
        TIssue parent = scheme;
        parent.AddSubIssue(MakeIntrusive<TIssue>(denied));
        check({parent}, Ydb::StatusIds::SCHEME_ERROR, "KIKIMR_SCHEME_ERROR");

        check({scheme, denied}, Ydb::StatusIds::UNAUTHORIZED, "KIKIMR_ACCESS_DENIED");
        check({denied, scheme}, Ydb::StatusIds::UNAUTHORIZED, "KIKIMR_ACCESS_DENIED");

        TIssue fatal("Execution failed");
        fatal.SetCode(TIssuesIds::CORE_RUNTIME_ERROR, TSeverityIds::S_FATAL);
        check({scheme, fatal}, Ydb::StatusIds::INTERNAL_ERROR, "CORE_RUNTIME_ERROR");
        check({fatal, denied}, Ydb::StatusIds::UNAUTHORIZED, "KIKIMR_ACCESS_DENIED");

        TIssue badType("Bad column type");
        badType.SetCode(TIssuesIds::KIKIMR_BAD_COLUMN_TYPE, TSeverityIds::S_ERROR);
        TIssue noDefault("No default value");
        noDefault.SetCode(TIssuesIds::KIKIMR_NO_COLUMN_DEFAULT_VALUE, TSeverityIds::S_ERROR);
        check({badType, noDefault}, Ydb::StatusIds::BAD_REQUEST, "BAD_REQUEST");
        check({noDefault, badType}, Ydb::StatusIds::BAD_REQUEST, "BAD_REQUEST");
        check({scheme, badType}, Ydb::StatusIds::GENERIC_ERROR, "GENERIC_ERROR");
    }

    Y_UNIT_TEST(SuccessHasNoReason) {
        auto ctx = MakeIntrusive<TTestContext<TOperationRequest>>();
        TOperationRequest request(ctx.Get(), [](std::unique_ptr<IRequestOpCtx>, const IFacilityProvider&) {});
        TAuditCapture audit;
        audit.Attach(request);
        request.ReplyWithYdbStatus(Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(audit.Count, 1);
        UNIT_ASSERT(!audit.Parts.contains("reason"));
    }

    Y_UNIT_TEST(ExistingReasonIsNotDuplicated) {
        auto ctx = MakeIntrusive<TTestContext<TOperationRequest>>();
        TOperationRequest request(ctx.Get(), [](std::unique_ptr<IRequestOpCtx>, const IFacilityProvider&) {});
        TAuditCapture audit;
        audit.Attach(request);
        request.AddAuditLogPart("reason", "Access to database denied");
        request.ReplyWithYdbStatus(Ydb::StatusIds::UNAUTHORIZED);
        UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "Access to database denied");
    }
}
} // namespace NKikimr::NGRpcService
