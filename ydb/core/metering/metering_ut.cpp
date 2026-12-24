#include "metering.h"

#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/logger/record.h>
#include <library/cpp/testing/unittest/registar.h>

#include <cerrno>

namespace NKikimr::NMetering {
namespace {

class TFailOnceBackend final : public TLogBackend {
public:
    void WriteData(const TLogRecord& record) override {
        if (++Attempts == 1) {
            ythrow TSystemError(EBADF) << "write failed";
        }
        Written.assign(record.Data, record.Len);
    }

    void ReopenLog() override {}

    ui32 Attempts = 0;
    TString Written;
};

class TMeteringTestRuntime : public NActors::TTestActorRuntimeBase {
public:
    TMeteringTestRuntime() {
        InitNodes();
        AppendToLogSettings(NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX,
            NKikimrServices::EServiceKikimr_Name<NActors::NLog::EComponent>);
        IsInitialized = true;
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TMeteringWriterTest) {
    Y_UNIT_TEST(ContinuesAfterSystemError) {
        TMeteringTestRuntime runtime;
        THolder<TFailOnceBackend> backend = MakeHolder<TFailOnceBackend>();
        TFailOnceBackend* sink = backend.Get();
        NActors::TActorId writer = runtime.Register(CreateMeteringWriter(std::move(backend)).Release());
        NActors::TActorId sender = runtime.AllocateEdgeActor();

        runtime.Send(writer, sender, new TEvMetering::TEvWriteMeteringJson(R"({"id":1})"));
        runtime.Send(writer, sender, new TEvMetering::TEvWriteMeteringJson(R"({"id":2})"));
        UNIT_ASSERT(runtime.FindActor(writer));
        UNIT_ASSERT_VALUES_EQUAL(sink->Attempts, 2);
        UNIT_ASSERT_VALUES_EQUAL(sink->Written, R"({"id":2})");
    }
}

} // namespace NKikimr::NMetering
