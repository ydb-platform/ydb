#include "wilson_uploader.h"

#include <ydb/library/actors/core/mon.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/stream/str.h>

namespace NWilson {

    Y_UNIT_TEST_SUITE(TWilsonUploaderMonitoring) {
        Y_UNIT_TEST(ShowsSentSpanCount) {
            auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
            counters->GetCounter("WilsonUploaderSentSpans", true)->Add(3);
            counters->GetCounter("WilsonUploaderSentBytes", true)->Add(128);

            TWilsonUploaderParams params;
            params.CollectorUrl = "grpc://127.0.0.1:4317";
            params.Counters = counters;

            NActors::TTestActorRuntimeBase runtime;
            runtime.Initialize();
            runtime.GetLogSettings(0)->Append(
                NKikimrServices::EServiceKikimr_MIN,
                NKikimrServices::EServiceKikimr_MAX,
                NKikimrServices::EServiceKikimr_Name);
            const auto uploader = runtime.Register(CreateWilsonUploader(std::move(params)));
            const auto edge = runtime.AllocateEdgeActor();
            NMonitoring::TMonService2HttpRequest request(nullptr, nullptr, nullptr, nullptr, "/wilson", nullptr);
            // Deliver the request after the bootstrap event already queued by registration.
            runtime.SendAsync(NActors::IEventHandle::Create(uploader, edge, NActors::NewEvent<NActors::NMon::TEvHttpInfo>(request)));

            const auto response = runtime.GrabEdgeEvent<NActors::NMon::TEvHttpInfoRes>(edge, TDuration::Seconds(5));
            UNIT_ASSERT(response);
            TStringStream html;
            response->Get()->Output(html);
            UNIT_ASSERT_STRING_CONTAINS(html.Str(), "Sent spans: 3");
        }
    }
}
