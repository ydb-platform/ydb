#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/opt/rbo/html_log/cpp/optimizer_trace_output.h>
#include <ydb/core/kqp/opt/rbo/html_log/monitor/kqp_rbo_monitor.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/library/actors/core/mon.h>
#include <library/cpp/monlib/service/mon_service_http_request.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/stream/str.h>

namespace NKikimr::NKqp {
namespace {

struct TMonitorRequest : NMonitoring::TMonService2HttpRequest {
    TMonitorRequest()
        : TMonService2HttpRequest(nullptr, nullptr, nullptr, nullptr, "/actors/kqp_node", nullptr)
    {}
    const TCgiParameters& GetParams() const override { return Params; }
    TCgiParameters Params;
};

Y_UNIT_TEST_SUITE(KqpRboMonitor) {
    Y_UNIT_TEST(OnlyExplicitCompilationsAppearOnKqpNode) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableNewRBO(true);
        config.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        config.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr{TKikimrSettings(config)};
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto fetch = [&](TString id = {}, TString token = {}) {
            TMonitorRequest request;
            request.Params.emplace("view", "rbo");
            if (id) request.Params.emplace("capture", id);
            auto sender = runtime.AllocateEdgeActor();
            runtime.Send(new NActors::IEventHandle(MakeKqpNodeServiceID(runtime.GetNodeId(0)),
                sender, new NMon::TEvHttpInfo(request, token)));
            auto reply = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(sender, TDuration::Seconds(10));
            UNIT_ASSERT_C(reply, "KQP Node did not respond");
            TStringStream body;
            reply->Get()->Output(body);
            return body.Str();
        };
        auto explain = [&](const TString& query) {
            auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().TraceId("rbo:Named query")
                    .ExecMode(NYdb::NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        explain("SELECT Key FROM `/Root/KeyValue` WHERE Key = 1u;");
        UNIT_ASSERT(!fetch().Contains("capture="));
        explain("/* rbo-trace */ SELECT Value FROM `/Root/KeyValue` WHERE Key = 2u;");
        const auto index = fetch();
        UNIT_ASSERT_C(index.Contains("capture="), index);
        UNIT_ASSERT(!index.Contains("KeyValue"));
        UNIT_ASSERT(index.Contains("Save HTML"));
        const auto id = TStringBuf(index).SubStr(index.find("capture=") + 8).Before('"');
        const auto html = fetch(TString(id));
        UNIT_ASSERT(html.StartsWith("HTTP/1.1 200 OK"));
        UNIT_ASSERT(html.Contains("Cache-Control: no-store"));
        UNIT_ASSERT(html.Contains("sandbox allow-scripts"));
        UNIT_ASSERT(html.Contains("<!doctype html>"));
        UNIT_ASSERT(html.Contains("\"name\":\"Named query\""));
        UNIT_ASSERT(html.Contains("\"title\":\"Query text\""));
        UNIT_ASSERT(html.Contains("\"title\":\"AST before RewriteSelect\""));
        UNIT_ASSERT(html.Contains("\"title\":\"AST after RewriteSelect\""));
        UNIT_ASSERT(html.Contains("\"title\":\"Final RBO plan\""));
        UNIT_ASSERT(html.Contains("\"title\":\"Final physical query\""));
        UNIT_ASSERT(html.Contains("\"type\":\"complete\""));
        UNIT_ASSERT(html.EndsWith("</body></html>\n"));
        UNIT_ASSERT(fetch("unavailable").StartsWith("HTTP/1.1 404"));
        UNIT_ASSERT(index.Contains(NRboMonitor::TCapture::TypeMarker));
        explain("/* rbo-trace types */ SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = 3u;");
        const auto typedIndex = fetch();
        const auto typedId = TStringBuf(typedIndex).SubStr(typedIndex.find("capture=") + 8).Before('"');
        UNIT_ASSERT(!typedId.empty() && typedId != id);
        const auto typed = fetch(TString(typedId));
        UNIT_ASSERT(typed.Contains("\"title\":\"Original plan\""));
        UNIT_ASSERT(typed.Contains("\"title\":\"Final physical query\""));
        auto& app = runtime.GetAppData(0);
        const auto admin = NACLib::TUserToken("developer", {"admins"}).SerializeAsString();
        app.EnforceUserTokenRequirement = true;
        UNIT_ASSERT(fetch(TString(id), admin).StartsWith("HTTP/1.1 403"));
        app.AdministrationAllowedSIDs = {"admins"};
        UNIT_ASSERT(fetch(TString(id)).StartsWith("HTTP/1.1 403"));
        UNIT_ASSERT(fetch(TString(id), admin).StartsWith("HTTP/1.1 200 OK"));
    }

    Y_UNIT_TEST(FileOnlyDoesNotPublishToKqpNode) {
        auto capture = MakeIntrusive<NRboMonitor::TCapture>(
            NWilson::TTraceId{}, nullptr, "SQL", NRboMonitor::TDestination{.File = "trace.html"});
        UNIT_ASSERT(capture->Destination.Enabled());
        UNIT_ASSERT(!capture->Destination.Preview);
        UNIT_ASSERT(!capture->Append(optimizer_trace::TraceEvent::Begin));
        UNIT_ASSERT(!capture->Take(true));
    }

    Y_UNIT_TEST(InterruptedCaptureDropsPendingHeadersButKeepsEarlierDocuments) {
        using optimizer_trace::TraceEvent;
        auto capture = MakeIntrusive<NRboMonitor::TCapture>(NWilson::TTraceId{}, nullptr, "SQL");
        UNIT_ASSERT(capture->Append(TraceEvent::Begin));
        UNIT_ASSERT(capture->Append(TraceEvent::Record, "first"));
        UNIT_ASSERT(capture->Append(TraceEvent::Checkpoint));
        UNIT_ASSERT(capture->Append(TraceEvent::Record, "complete"));
        UNIT_ASSERT(capture->Append(TraceEvent::Complete));
        UNIT_ASSERT(capture->Append(TraceEvent::Begin));
        UNIT_ASSERT(capture->Append(TraceEvent::Record, "second"));
        UNIT_ASSERT(capture->Append(TraceEvent::Checkpoint));
        UNIT_ASSERT(capture->Append(TraceEvent::Record, "pending stage"));
        auto data = capture->Take(false);
        UNIT_ASSERT(data && !data->Success && !data->Truncated);
        UNIT_ASSERT_VALUES_EQUAL(data->Records,
            "<template class=\"rbo-query\">\nfirstcomplete</template>\n"
            "<template class=\"rbo-query\" data-incomplete>\nsecond</template>\n");
        UNIT_ASSERT(!capture->Append(TraceEvent::Record, "late"));

        auto empty = MakeIntrusive<NRboMonitor::TCapture>(NWilson::TTraceId{}, nullptr, "SQL");
        UNIT_ASSERT(empty->Append(TraceEvent::Begin));
        UNIT_ASSERT(empty->Append(TraceEvent::Record, "pending trace"));
        UNIT_ASSERT(!empty->Take(false));
    }

    Y_UNIT_TEST(ExpiredAndOversizedCapturesAreBounded) {
        NRboMonitor::TArchive archive;
        const auto start = TInstant::Seconds(100);
        for (size_t i = 0; i < 10; ++i) {
            auto capture = MakeIntrusive<NRboMonitor::TCapture>(NWilson::TTraceId{}, nullptr, "SQL");
            using optimizer_trace::TraceEvent;
            UNIT_ASSERT(capture->Append(TraceEvent::Begin));
            UNIT_ASSERT(capture->Append(TraceEvent::Record, "tile"));
            UNIT_ASSERT(capture->Append(TraceEvent::Checkpoint));
            UNIT_ASSERT(!capture->Append(TraceEvent::Record, std::string(NRboMonitor::TCapture::MaxBytes, 'x')));
            auto data = capture->Take(false);
            UNIT_ASSERT(data && data->Truncated && data->Records.EndsWith("</template>\n"));
            UNIT_ASSERT(data->Records.Contains("data-incomplete"));
            UNIT_ASSERT(!capture->Take(false));
            archive.Add(std::move(data), start);
        }
        const auto index = archive.Page({}, start);
        UNIT_ASSERT(index.Contains("8 MiB limit"));
        size_t count = 0;
        for (auto pos = index.find("Save HTML"); pos != TString::npos; pos = index.find("Save HTML", pos + 1)) ++count;
        UNIT_ASSERT_VALUES_EQUAL(count, NRboMonitor::TArchive::MaxCaptures);
        UNIT_ASSERT(!archive.Page({}, start + TDuration::Minutes(5)).Contains("capture="));
    }
}

} // namespace
} // namespace NKikimr::NKqp
