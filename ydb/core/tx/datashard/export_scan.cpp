#include "export_common.h"
#include "export_scan.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/tablet_flat/flat_row_state.h>
#include <ydb/core/tablet_flat/flat_scan_spent.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/generic/bitmap.h>
#include <util/string/builder.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::DATASHARD_BACKUP

namespace NKikimr {
namespace NDataShard {

using namespace NActors;
using namespace NExportScan;
using namespace NTable;

class TExportScan: private NActors::TActorWithExceptionHandler<NActors::IActorCallback>, public NTable::IScan {
    enum EStateBits {
        ES_REGISTERED = 0, // Actor is registered
        ES_INITIALIZED, // Seek(...) was called
        ES_UPLOADER_READY,
        ES_BUFFER_SENT,
        ES_NO_MORE_DATA,

        ES_COUNT,
    };

    struct TStats: public IBuffer::TStats {
        TStats()
            : IBuffer::TStats()
        {
            auto counters = GetServiceCounters(AppData()->Counters, "tablets")->GetSubgroup("subsystem", "export");

            MonRows = counters->GetCounter("Rows", true);
            MonBytesRead = counters->GetCounter("BytesRead", true);
            MonBytesSent = counters->GetCounter("BytesSent", true);
        }

        void Aggr(ui64 rows, ui64 bytesRead, ui64 bytesSent) {
            Rows += rows;
            BytesRead += bytesRead;
            BytesSent += bytesSent;

            *MonRows += rows;
            *MonBytesRead += bytesRead;
            *MonBytesSent += bytesSent;
        }

        void Aggr(const IBuffer::TStats& stats) {
            Aggr(stats.Rows, stats.BytesRead, stats.BytesSent);
        }

        TString ToString() const {
            return TStringBuilder()
                << "Stats { "
                    << " Rows: " << Rows
                    << " BytesRead: " << BytesRead
                    << " BytesSent: " << BytesSent
                << " }";
        }

    private:
        ::NMonitoring::TDynamicCounters::TCounterPtr MonRows;
        ::NMonitoring::TDynamicCounters::TCounterPtr MonBytesRead;
        ::NMonitoring::TDynamicCounters::TCounterPtr MonBytesSent;
    };

    bool IsReady() const {
        return State.Test(ES_REGISTERED) && State.Test(ES_INITIALIZED);
    }

    void MaybeReady() {
        if (IsReady()) {
            Send(Uploader, new TEvExportScan::TEvReady());
        }
    }

    EScan MaybeSendBuffer() {
        const bool noMoreData = State.Test(ES_NO_MORE_DATA);

        if (!noMoreData && !Buffer->IsFilled()) {
            return EScan::Feed;
        }

        if (!State.Test(ES_UPLOADER_READY) || State.Test(ES_BUFFER_SENT)) {
            Spent->Alter(false);
            return EScan::Sleep;
        }

        IBuffer::TStats stats;
        THolder<IEventBase> ev{Buffer->PrepareEvent(noMoreData, stats)};

        if (!ev) {
            Success = false;
            Error = Buffer->GetError();
            YDB_LOG_ERROR("[Export] Failed to prepare buffer",
                {"error", Error});
            return EScan::Final;
        }

        Send(Uploader, std::move(ev));
        State.Set(ES_BUFFER_SENT);
        Stats->Aggr(stats);

        if (noMoreData) {
            Spent->Alter(false);
            return EScan::Sleep;
        }

        return EScan::Feed;
    }

    void Handle(TEvExportScan::TEvReset::TPtr&) {
        Y_ENSURE(IsReady());

        YDB_LOG_DEBUG("[Export] Handle TEvExportScan::TEvReset");

        Stats.Reset(new TStats);
        State.Reset(ES_UPLOADER_READY).Reset(ES_BUFFER_SENT).Reset(ES_NO_MORE_DATA);
        Spent->Alter(true);
        Driver->Touch(EScan::Reset);
    }

    void Handle(TEvExportScan::TEvFeed::TPtr&) {
        Y_ENSURE(IsReady());

        YDB_LOG_DEBUG("[Export] Handle TEvExportScan::TEvFeed");

        State.Set(ES_UPLOADER_READY).Reset(ES_BUFFER_SENT);
        Spent->Alter(true);
        if (const auto next = MaybeSendBuffer(); next != EScan::Sleep) {
            Driver->Touch(next);
        }
    }

    void Handle(TEvExportScan::TEvFinish::TPtr& ev) {
        Y_ENSURE(IsReady());

        YDB_LOG_DEBUG("[Export] Handle TEvExportScan::TEvFinish",
            {"msg", ev->Get()->ToString()});

        Success = ev->Get()->Success;
        Error = ev->Get()->Error;
        DataDigest = std::move(ev->Get()->DataDigest);
        Driver->Touch(EScan::Final);
    }

public:

    NActors::NStructuredLog::TStructuredMessage LogPrefix() {
        return YDB_LOG_CREATE_MESSAGE(
            {"actorClassName", "ExportScan"},
            {"selfId", this->SelfId()});
    }

    explicit TExportScan(std::function<IActor*()>&& createUploaderFn, IBuffer::TPtr buffer)
        : TActorWithExceptionHandler(static_cast<TReceiveFunc>(&TExportScan::StateWork), NKikimrServices::TActivity::EXPORT_SCAN_ACTOR)
        , CreateUploaderFn(std::move(createUploaderFn))
        , Buffer(std::move(buffer))
        , Stats(new TStats)
        , Driver(nullptr)
        , Success(false)
    {
    }

    void Describe(IOutputStream& o) const override {
        o << "ExportScan { "
              << "Uploader: " << Uploader
              << Stats->ToString() << " "
              << "Success: " << Success
              << "Error: " << Error
          << " }";
    }

    IScan::TInitialState Prepare(IDriver* driver, TIntrusiveConstPtr<TScheme> scheme) override {
        TlsActivationContext->AsActorContext().RegisterWithSameMailbox(this);

        Driver = driver;
        Scheme = std::move(scheme);
        Spent = new TSpent(TAppData::TimeProvider.Get());

        return {EScan::Feed, {}};
    }

    void Registered(TActorSystem* sys, const TActorId&) override {
        Uploader = sys->Register(CreateUploaderFn(), TMailboxType::HTSwap, AppData()->BatchPoolId);

        State.Set(ES_REGISTERED);
        MaybeReady();
    }

    EScan Seek(TLead& lead, ui64) override {
        lead.To(Scheme->Tags(), {}, ESeek::Lower);
        Buffer->Clear();
        Buffer->ColumnsOrder(Scheme->Tags());

        State.Set(ES_INITIALIZED);
        MaybeReady();

        Spent->Alter(true);
        return EScan::Feed;
    }

    EScan Feed(TArrayRef<const TCell>, const TRow& row) override {
        if (!Buffer->Collect(row)) {
            Success = false;
            Error = Buffer->GetError();
            YDB_LOG_ERROR("[Export] Feed: Buffer collect failed",
                {"error", Error});
            return EScan::Final;
        }

        return MaybeSendBuffer();
    }

    EScan Exhausted() override {
        State.Set(ES_NO_MORE_DATA);
        return MaybeSendBuffer();
    }

    TAutoPtr<IDestructable> Finish(EStatus status) override {
        auto outcome = EExportOutcome::Success;
        if (status != EStatus::Done) {
            outcome = status == EStatus::Exception
                ? EExportOutcome::Error
                : EExportOutcome::Aborted;
        } else if (!Success) {
            outcome = EExportOutcome::Error;
        }

        PassAway();
        return new TExportScanProduct(
            outcome, Error, Stats->BytesRead, Stats->Rows, std::move(DataDigest));
    }

    bool OnUnhandledException(const std::exception& exc) override {
        if (!Driver) {
            return false;
        }
        Driver->Throw(exc);
        return true;
    }

    void PassAway() override {
        if (const auto& actorId = std::exchange(Uploader, {})) {
            Send(actorId, new TEvents::TEvPoisonPill());
        }

        IActorCallback::PassAway();
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix());
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExportScan::TEvReset, Handle);
            hFunc(TEvExportScan::TEvFeed, Handle);
            hFunc(TEvExportScan::TEvFinish, Handle);
        }
    }

private:
    std::function<IActor*()> CreateUploaderFn;
    IBuffer::TPtr Buffer;

    TActorId Uploader;
    THolder<TStats> Stats;

    IDriver* Driver;
    TIntrusiveConstPtr<TScheme> Scheme;
    TAutoPtr<TSpent> Spent;

    TBitMap<EStateBits::ES_COUNT> State;
    bool Success;
    TString Error;
    TString DataDigest;

}; // TExportScan

NTable::IScan* CreateExportScan(IBuffer::TPtr buffer, std::function<IActor*()>&& createUploaderFn) {
    return new TExportScan(std::move(createUploaderFn), std::move(buffer));
}

} // NDataShard
} // NKikimr


#undef YDB_LOG_THIS_FILE_COMPONENT

