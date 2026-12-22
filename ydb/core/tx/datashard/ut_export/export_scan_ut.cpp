#include <ydb/core/tx/datashard/export_scan.h>

#include <ydb/core/tablet_flat/flat_util_misc.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDataShard {
namespace {

class TFailingBuffer : public NExportScan::IBuffer {
public:
    void ColumnsOrder(const TVector<ui32>&) override {}
    bool Collect(const NTable::IScan::TRow&) override { return true; }
    void Clear() override {}
    bool IsFilled() const override { return false; }
    ui64 GetMemoryBytes() const override { return 0; }
    TString GetError() const override { return "last flush failed"; }

    IEventBase* PrepareEvent(bool last, TStats&) override {
        Y_ENSURE(last);
        return nullptr;
    }
};

class TTestUploader : public TActor<TTestUploader> {
public:
    explicit TTestUploader(TActorId edge)
        : TActor(&TTestUploader::StateWork)
        , Edge(edge)
    {}

    void StateWork(IEventHandle::TPtr& ev) {
        if (ev->GetTypeRewrite() == TEvExportScan::EvReady) {
            Send(ev->Forward(Edge));
        } else {
            PassAway();
        }
    }

private:
    const TActorId Edge;
};

struct TTestDriver : NTable::IDriver {
    NTable::IScan* Scan = nullptr;
    TAutoPtr<IDestructable> Result;

    void Touch(NTable::EScan state) override {
        UNIT_ASSERT_EQUAL(state, NTable::EScan::Final);
        UNIT_ASSERT(!Result);
        Result = Scan->Finish(NTable::EStatus::Done);
    }

    void Throw(const std::exception& e) override { UNIT_FAIL(e.what()); }
    ui64 GetTotalCpuTimeUs() const override { return 0; }
};

} // namespace

Y_UNIT_TEST_SUITE(ExportScan) {
    Y_UNIT_TEST(LastFlushFailsAfterExhausted) {
        TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto edge = runtime.AllocateEdgeActor();
        TTestDriver driver;

        const auto exhausted = runtime.RunCall([&] {
            TVector<NTable::TColumn> columns;
            columns.emplace_back("key", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Uint64), "").KeyOrder = 0;
            driver.Scan = CreateExportScan(MakeHolder<TFailingBuffer>(), [edge] { return new TTestUploader(edge); });
            driver.Scan->Prepare(&driver, NTable::TRowScheme::Make(columns, NUtil::TAsIs()));
            NTable::TLead lead;
            UNIT_ASSERT_EQUAL(driver.Scan->Seek(lead, 0), NTable::EScan::Feed);
            return driver.Scan->Exhausted();
        });
        UNIT_ASSERT_EQUAL(exhausted, NTable::EScan::Sleep);

        // The uploader accepts the last part only after the scan has gone to sleep.
        auto ready = runtime.GrabEdgeEventRethrow<TEvExportScan::TEvReady>(edge);
        runtime.Send(ready->Sender, edge, new TEvExportScan::TEvFeed());

        UNIT_ASSERT(driver.Result);
        const auto* product = static_cast<TExportScanProduct*>(driver.Result.Get());
        UNIT_ASSERT_EQUAL(product->Outcome, EExportOutcome::Error);
        UNIT_ASSERT_VALUES_EQUAL(product->Error, "last flush failed");
    }
}

} // namespace NKikimr::NDataShard
