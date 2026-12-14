#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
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

    void Reply(grpc::ByteBuffer*, ui32, NYdbGrpc::IRequestContextBase::EStreamCtrl) override {
    }

private:
    typename TRpc::TRequest Request;
    bool Stream;
};

using TBiStreamRequest = TGRpcRequestBiStreamWrapper<TRpcServices::EvGrpcRuntimeRequest,
    Ydb::Table::ReadTableRequest, Ydb::Table::ReadTableResponse>;

class TTestBiStreamContext : public TBiStreamRequest::IStreamCtx {
public:
    void Cancel() override {}
    void Attach(TActorId) override {}
    bool Read() override { return true; }
    bool Finish(const grpc::Status&) override { return true; }
    NYdbGrpc::TAuthState& GetAuthState() const override { return AuthState; }
    TString GetPeerName() const override { return "127.0.0.1"; }
    TVector<TStringBuf> GetPeerMetaValues(TStringBuf) const override { return {}; }
    grpc_compression_level GetCompressionLevel() const override { return GRPC_COMPRESS_LEVEL_NONE; }
    void UseDatabase(const TString&) override {}
    TString GetRpcMethodName() const override { return {}; }
    bool Write(Ydb::Table::ReadTableResponse&&, const grpc::WriteOptions& = {}) override { return true; }
    bool WriteAndFinish(Ydb::Table::ReadTableResponse&&, const grpc::Status&) override { return true; }
    bool WriteAndFinish(Ydb::Table::ReadTableResponse&&, const grpc::WriteOptions&, const grpc::Status&) override { return true; }

private:
    mutable NYdbGrpc::TAuthState AuthState{true};
};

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
        operation.add_issues()->set_issue_code(NKikimrIssues::TIssuesIds::PATH_NOT_EXIST);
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

    Y_UNIT_TEST(QueryReasonUsesNestedErrorCode) {
        using TQuery = TGrpcRequestOperationCall<Ydb::Table::ExecuteDataQueryRequest, Ydb::Table::ExecuteDataQueryResponse>;
        auto ctx = MakeIntrusive<TTestContext<TQuery>>();
        TQuery request(ctx.Get(), [](std::unique_ptr<IRequestOpCtx>, const IFacilityProvider&) {});
        TAuditCapture audit;
        audit.Attach(request);
        Ydb::Operations::Operation operation;
        operation.set_ready(true);
        operation.set_status(Ydb::StatusIds::GENERIC_ERROR);
        auto* issue = operation.add_issues();
        issue->set_issue_code(NYql::TIssuesIds::CORE_EXEC);
        auto* cause = issue->add_issues();
        cause->set_issue_code(NYql::TIssuesIds::CORE_RUNTIME_ERROR);
        cause->set_message("Ensure failed: private parameter");
        request.SendOperation(operation);
        UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "CORE_RUNTIME_ERROR");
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

    Y_UNIT_TEST(SerializedStreamPreservesIssueCodeAndCompletesOnce) {
        for (const auto flag : {IRequestCtx::EStreamCtrl::CONT, IRequestCtx::EStreamCtrl::FINISH}) {
            auto ctx = MakeIntrusive<TTestContext<TStreamRequest>>(true);
            TStreamRequest request(ctx.Get(), [](std::unique_ptr<IRequestNoOpCtx>, const IFacilityProvider&) {});
            TAuditCapture audit;
            audit.Attach(request);
            Ydb::Table::ReadTableResponse response;
            response.set_status(Ydb::StatusIds::SCHEME_ERROR);
            response.add_issues()->set_issue_code(NYql::TIssuesIds::KIKIMR_SCHEME_ERROR);
            request.SendStreamResponse(response, flag);
            UNIT_ASSERT_VALUES_EQUAL(audit.Count, flag == IRequestCtx::EStreamCtrl::FINISH ? 1 : 0);
            request.FinishStream(response.status());
            UNIT_ASSERT_VALUES_EQUAL(audit.Count, 1);
            UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "KIKIMR_SCHEME_ERROR");
        }
    }

    Y_UNIT_TEST(TypedStreamPreservesIssueCode) {
        auto ctx = MakeIntrusive<TTestContext<TStreamRequest>>(true);
        TStreamRequest request(ctx.Get(), [](std::unique_ptr<IRequestNoOpCtx>, const IFacilityProvider&) {});
        TAuditCapture audit;
        audit.Attach(request);
        Ydb::Table::ReadTableResponse response;
        response.set_status(Ydb::StatusIds::SCHEME_ERROR);
        response.add_issues()->set_issue_code(NYql::TIssuesIds::KIKIMR_SCHEME_ERROR);
        static_cast<IRequestCtx&>(request).Reply(&response, response.status());
        request.FinishStream(response.status());
        UNIT_ASSERT_VALUES_EQUAL(audit.Count, 1);
        UNIT_ASSERT_VALUES_EQUAL(audit.Reason(), "KIKIMR_SCHEME_ERROR");
    }

    Y_UNIT_TEST_TWIN(SerializedUnaryUsesRaisedIssueCode, UseRope) {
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
        NYql::IssueToMessage(issue, operation->add_issues());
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

    Y_UNIT_TEST_TWIN(BiStreamPreservesIssueCodeAndCompletesOnce, SeparateFinish) {
        auto ctx = MakeIntrusive<TTestBiStreamContext>();
        TBiStreamRequest request(ctx);
        TAuditCapture audit;
        audit.Attach(request);
        Ydb::Table::ReadTableResponse response;
        response.set_status(Ydb::StatusIds::SCHEME_ERROR);
        response.add_issues()->set_issue_code(NYql::TIssuesIds::KIKIMR_SCHEME_ERROR);
        if (SeparateFinish) {
            request.Write(std::move(response));
        } else {
            request.WriteAndFinish(std::move(response), Ydb::StatusIds::SCHEME_ERROR);
        }
        request.Finish(Ydb::StatusIds::SCHEME_ERROR);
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

    Y_UNIT_TEST(DeepIssueTreePreservesFirstInnermostError) {
        Ydb::Table::ReadTableResponse response;
        auto* current = response.add_issues();
        for (ui32 i = 0; i < 16; ++i) {
            current->set_issue_code(NYql::TIssuesIds::CORE_EXEC);
            current = current->add_issues();
        }
        current->add_issues()->set_issue_code(NYql::TIssuesIds::KIKIMR_BAD_COLUMN_TYPE);
        current->add_issues()->set_issue_code(NYql::TIssuesIds::KIKIMR_SCHEME_ERROR);
        TAuditIssue issue;
        issue.CaptureResponse(response);
        NYql::TIssueManager manager;
        TAuditLogParts parts;
        issue.AddReason(parts, Ydb::StatusIds::SCHEME_ERROR, manager);
        UNIT_ASSERT_VALUES_EQUAL(parts.at("reason"), "KIKIMR_BAD_COLUMN_TYPE");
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
