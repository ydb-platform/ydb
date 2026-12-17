#include <ydb/core/persqueue/public/describer/describer.h>

#include <ydb/core/base/path.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NPQ::NDescriber {
namespace {

using namespace NActors;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;

class TFakeSchemeCache: public TActorBootstrapped<TFakeSchemeCache> {
public:
    TFakeSchemeCache(int childrenCount, ui32* requests)
        : ChildrenCount(childrenCount)
        , Requests(requests)
    {
    }

    void Bootstrap() {
        Become(&TFakeSchemeCache::StateWork);
    }

    STRICT_STFUNC(StateWork,
        hFunc(TEvTxProxySchemeCache::TEvNavigateKeySet, Handle);
    )

private:
    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& ev) {
        ++*Requests;
        auto request = std::move(ev->Get()->Request);
        for (auto& entry : request->ResultSet) {
            UNIT_ASSERT_VALUES_EQUAL(CanonizePath(JoinPath(entry.Path)), "/Root/table1/feed");
            entry.Status = TNavigate::EStatus::Ok;
            entry.Kind = TNavigate::KindCdcStream;
            auto self = MakeIntrusive<TNavigate::TDirEntryInfo>();
            self->Info.SetName("feed");
            entry.Self = self;
            if (ChildrenCount >= 0) {
                auto list = MakeIntrusive<TNavigate::TListNodeEntry>();
                for (int i = 0; i < ChildrenCount; ++i) {
                    list->Children.emplace_back(
                        "streamImpl" + ToString(i), TPathId(1, i + 1), TNavigate::KindTopic);
                }
                entry.ListNodeEntry = list;
            }
        }
        Send(ev->Sender, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(std::move(request)));
    }

    const int ChildrenCount;
    ui32* Requests;
};

} // namespace

Y_UNIT_TEST_SUITE(DescriberCdcChildren) {
    Y_UNIT_TEST(MalformedChildrenAreNotFound) {
        for (const int childrenCount : {-1, 0, 2}) {
            TTestBasicRuntime runtime(1, false);
            runtime.Initialize(TAppPrepare().Unwrap());
            ui32 requests = 0;
            const auto schemeCache = runtime.Register(new TFakeSchemeCache(childrenCount, &requests));
            runtime.EnableScheduleForActor(schemeCache);
            runtime.RegisterService(MakeSchemeCacheID(), schemeCache);

            const auto edge = runtime.AllocateEdgeActor();
            std::unordered_set<TString> topics{"/Root/table1/feed"};
            runtime.Register(CreateDescriberActor(edge, "/Root", std::move(topics)));

            auto response = runtime.GrabEdgeEvent<TEvDescribeTopicsResponse>(edge, TDuration::Seconds(5));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(requests, 1u);
            UNIT_ASSERT(response->Get()->Topics.contains("/Root/table1/feed"));
            const auto& info = response->Get()->Topics.at("/Root/table1/feed");
            UNIT_ASSERT_VALUES_EQUAL(info.Status, EStatus::NOT_FOUND);
            UNIT_ASSERT(info.CdcStream);
        }
    }
}

} // namespace NKikimr::NPQ::NDescriber
