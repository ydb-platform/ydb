#include <ydb/core/base/appdata.h>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/kqp/common/compilation/column_expressions.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {
namespace {

using TRequest = NPrivateEvents::TEvValidateColumnExpressionsRequest;
using TResponse = NPrivateEvents::TEvValidateColumnExpressionsResponse;
using TBoardInfo = TEvStateStorage::TEvBoardInfo;
using TNavigate = TEvTxProxySchemeCache::TEvNavigateKeySet;
using TNavigateResult = TEvTxProxySchemeCache::TEvNavigateKeySetResult;

class TValidationTest {
public:
    explicit TValidationTest(ui32 nodes = 1)
        : Runtime(nodes)
    {
        NActors::TTestActorRuntime::TEgg egg;
        egg.App0 = new TAppData(0, 0, 0, 0, {}, nullptr, nullptr, nullptr, nullptr);
        Runtime.Initialize(std::move(egg));

        Edge = Runtime.AllocateEdgeActor();
        LocalCompiler = RegisterCompiler(0);
        SchemeCache = Runtime.AllocateEdgeActor();
        BoardProxy = Runtime.AllocateEdgeActor();
        Runtime.RegisterService(MakeSchemeCacheID(), SchemeCache);
        Runtime.RegisterService(MakeStateStorageProxyID(), BoardProxy);

        Validator = Runtime.Register(CreateColumnExpressionValidator(Edge, "/Root", {}));
        Runtime.EnableScheduleForActor(Validator);
    }

    TActorId RegisterCompiler(ui32 node) {
        const auto compiler = Runtime.AllocateEdgeActor(node);
        Runtime.RegisterService(MakeKqpColumnExpressionValidationID(Runtime.GetNodeId(node)), compiler, node);
        return compiler;
    }

    TActorId StartDiscovery() {
        const auto local = Runtime.GrabEdgeEvent<TRequest>(LocalCompiler);
        ReplyToValidation(*local, Ydb::StatusIds::OVERLOADED);

        auto navigate = Runtime.GrabEdgeEvent<TNavigate>(SchemeCache);
        auto request = std::move(navigate->Get()->Request);
        const TPathId domain(1, 1);
        request->ResultSet.front().DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(domain, domain);
        Runtime.Send(new IEventHandle(Validator, SchemeCache, new TNavigateResult(request.Release()), 0, navigate->Cookie));

        return Runtime.GrabEdgeEvent<TEvStateStorage::TEvResolveBoard>(BoardProxy)->Sender;
    }

    void ReplyToDiscovery(TActorId lookup, const TVector<TActorId>& compilers) {
        auto reply = MakeHolder<TBoardInfo>(TBoardInfo::EStatus::Ok, MakeKqpResourceExchangeBoardPath("/Root"));
        for (const auto& compiler : compilers) {
            reply->InfoEntries.emplace(compiler, TEvStateStorage::TBoardInfoEntry{});
        }
        Runtime.Send(new IEventHandle(Validator, lookup, reply.Release()));
    }

    void ReplyToValidation(const IEventHandle& request, Ydb::StatusIds::StatusCode status) {
        auto reply = MakeHolder<TResponse>();
        reply->Record.SetStatus(status);
        Runtime.Send(new IEventHandle(Validator, request.GetRecipientRewrite(), reply.Release(), 0, request.Cookie));
    }

    void CheckSuccess() {
        const auto result = Runtime.GrabEdgeEvent<TResponse>(Edge, TDuration::Seconds(15));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS, result->Get()->Record.GetError());
    }

    NActors::TTestActorRuntime Runtime;
    TActorId Edge;
    TActorId Validator;
    TActorId LocalCompiler;
    TActorId SchemeCache;
    TActorId BoardProxy;
};

Y_UNIT_TEST_SUITE(ColumnExpressionValidation) {
    Y_UNIT_TEST(RetriesLocalAfterDiscoveryTimeout) {
        TValidationTest test;
        const auto lookup = test.StartDiscovery();
        const auto retry = test.Runtime.GrabEdgeEvent<TRequest>(test.LocalCompiler, TDuration::Seconds(20));
        UNIT_ASSERT_C(retry, "Discovery exhausted the time for a local retry");

        NActors::TBlockEvents<TNavigate> lateDiscovery(test.Runtime, [&](const auto& ev) { return ev->Sender == test.Validator; });
        test.ReplyToDiscovery(lookup, {});
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT(lateDiscovery.empty());

        test.ReplyToValidation(*retry, Ydb::StatusIds::SUCCESS);
        test.CheckSuccess();
    }

}

} // namespace
} // namespace NKikimr::NKqp
