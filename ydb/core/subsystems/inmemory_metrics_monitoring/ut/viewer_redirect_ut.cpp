#include <ydb/core/subsystems/inmemory_metrics_monitoring/subsystem.h>
#include <ydb/library/actors/core/mon.h>
#include <ydb/library/actors/core/subsystems/inmemory_metrics.h>
#include <ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/monlib/service/mon_service_http_request.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/stream/str.h>

namespace NKikimr::NInMemoryMetricsMonitoring {
namespace {
using namespace NActors;

class TMetricsRequest : public NMonitoring::TMonService2HttpRequest {
    TStringBuf Uri;
    TCgiParameters Params;

public:
    explicit TMetricsRequest(TStringBuf uri)
        : TMonService2HttpRequest(nullptr, nullptr, nullptr, nullptr, {}, nullptr)
        , Uri(uri)
        , Params(uri.After('?'))
    {}

    TStringBuf GetUri() const override {
        return Uri;
    }

    const TCgiParameters& GetParams() const override {
        return Params;
    }
};

class TViewerFixture {
    TActorId Viewer;
    TActorId Client;
    TTestActorRuntimeBase Runtime;

public:
    TViewerFixture() {
        Runtime.SetupNodeSubSystems = [&](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem(MakeInMemoryMetricsRegistry({.MemoryBytes = 64 * 1024, .MaxLines = 8}));
            TConfig config;
            config.RegisterPage = [&](TActorSystem&, const TActorId& actor) { Viewer = actor; };
            setup->RegisterSubSystem(MakeInMemoryMetricsMonitoring(std::move(config)));
        };
        Runtime.Initialize();
        Client = Runtime.AllocateEdgeActor();
        UNIT_ASSERT(Viewer);
    }

    void Check(TStringBuf uri, NMon::IEvHttpInfoRes::EContentType type, TStringBuf text) {
        TMetricsRequest request(uri);
        Runtime.SendAsync(IEventHandle::Create(Viewer, Client, NActors::NewEvent<NMon::TEvHttpInfo>(request)));
        NMon::IEvHttpInfoRes::TPtr reply = Runtime.GrabEdgeEvent<NMon::IEvHttpInfoRes>(Client, TDuration::Seconds(2));
        UNIT_ASSERT(reply);
        UNIT_ASSERT(reply->Get()->GetContentType() == type);
        TStringStream out;
        reply->Get()->Output(out);
        UNIT_ASSERT_C(out.Str().Contains(text), out.Str());
    }
};
} // namespace

Y_UNIT_TEST_SUITE(TInMemoryMetricsViewerRedirectTest) {
    Y_UNIT_TEST(ViewerHtml) {
        TViewerFixture fixture;
        fixture.Check("/actors/metrics", NMon::IEvHttpInfoRes::Html,
            "\n<link rel='stylesheet' href='../static/metric-chart/chart.css'>");
        fixture.Check("/actors/metrics/", NMon::IEvHttpInfoRes::Custom,
            "HTTP/1.1 302 Found\r\nLocation: ../metrics\r\n");
    }

    Y_UNIT_TEST(OverviewHtmlPreservesQuery) {
        TViewerFixture fixture;
        fixture.Check("/actors/metrics?page=overview", NMon::IEvHttpInfoRes::Html,
            "\n<link rel='stylesheet' href='../static/metric-chart/chart.css'>");
        fixture.Check("/actors/metrics/?page=overview&x=a%2Fb&x=%3F", NMon::IEvHttpInfoRes::Custom,
            "HTTP/1.1 302 Found\r\nLocation: ../metrics?page=overview&x=a%2Fb&x=%3F\r\n");
    }

    Y_UNIT_TEST(JsonKeepsExistingRoute) {
        TViewerFixture fixture;
        fixture.Check("/actors/metrics/?format=json&line=0", NMon::IEvHttpInfoRes::Custom,
            "HTTP/1.1 400 Bad Request\r\n");
    }
}
} // namespace NKikimr::NInMemoryMetricsMonitoring
