#include "upload_rows.h"
#include "upload_rows_common_impl.h"

#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/aclib/user_context.h>

namespace NKikimr {
namespace NTxProxy {

class TUploadRowsRequestLimiter::TAttempt final : public TThrRefBase {
public:
    TAttempt(TUploadRowsRequestLimiter* limiter, ui64 bytes)
        : Limiter(limiter)
        , Bytes(bytes)
    {
        *Limiter->RetainedBytes += Bytes;
    }

    ~TAttempt() override {
        std::lock_guard lock(Limiter->Lock);
        *Limiter->RetainedBytes -= Bytes;
        Limiter->Busy = false;
    }

private:
    const TIntrusivePtr<TUploadRowsRequestLimiter> Limiter;
    const ui64 Bytes;
};

TUploadRowsRequestLimiter::TUploadRowsRequestLimiter(NMonitoring::TDynamicCounters::TCounterPtr retainedBytes)
    : RetainedBytes(std::move(retainedBytes))
{}

TIntrusivePtr<TThrRefBase> TUploadRowsRequestLimiter::TryAcquire(const TUploadRows& rows) {
    std::lock_guard lock(Lock);
    if (Busy) {
        return {};
    }
    ui64 bytes = 0;
    for (const auto& [key, value] : rows) {
        bytes += key.GetBuffer().size() + value.size();
    }
    auto attempt = MakeIntrusive<TAttempt>(this, bytes);
    Busy = true;
    return attempt;
}

class TUploadRowsInternal : public TUploadRowsBase<NKikimrServices::TActivity::UPLOAD_ROWS_INTERNAL> {
public:
    TUploadRowsInternal(
        TActorId sender,
        const TString& database,
        const TString& table,
        std::shared_ptr<const TVector<std::pair<TString, Ydb::Type>>> types,
        std::shared_ptr<const TVector<std::pair<TSerializedCellVec, TString>>>&& rows,
        TIntrusivePtr<NACLib::TUserContext> userCtx,
        EUploadRowsMode mode,
        bool writeToPrivateTable,
        bool writeToIndexImplTable,
        bool disableChangeCollection,
        ui64 cookie,
        TBackoff backoff,
        const NKikimrTxDataShard::TIndexBuildUploadFence* indexBuildUploadFence,
        std::optional<TColumnBuildTarget> columnBuild = std::nullopt,
        TIntrusivePtr<TUploadRowsRequestLimiter> requestLimiter = {})
        : TUploadRowsBase(std::move(rows), userCtx, TDuration::Max(), false, {}, std::move(requestLimiter))
        , Sender(sender)
        , Database(database)
        , Table(table)
        , ColumnTypes(types)
        , Cookie(cookie)
    {
        AllowWriteToPrivateTable = writeToPrivateTable;
        AllowWriteToIndexImplTable = writeToIndexImplTable;
        DisableChangeCollection = disableChangeCollection;
        if (indexBuildUploadFence) {
            IndexBuildUploadFence.CopyFrom(*indexBuildUploadFence);
        }

        switch (mode) {
            case EUploadRowsMode::Normal:
                // nothing
                break;
            case EUploadRowsMode::WriteToTableShadow:
                WriteToTableShadow = true;
                break;
            case EUploadRowsMode::UpsertIfExists:
                UpsertIfExists = true;
                break;
        }

        ColumnBuild = columnBuild;
        Backoff = backoff;
    }

private:
    const TString& GetDatabase() const override {
        return Database;
    }

    const TString& GetTable() const override {
        return Table;
    }

    bool CheckAccess(TString&) override {
        return true;
    }

    void SendResult(const NActors::TActorContext& ctx, const Ydb::StatusIds::StatusCode& status) override {
        auto ev = new TEvTxUserProxy::TEvUploadRowsResponse(status, Issues);
        ctx.Send(Sender, ev, 0, Cookie);
    }

    bool ValidateTable(TString& errorMessage) override {
        if (GetTableKind() != NSchemeCache::TSchemeCacheNavigate::KindTable) {
            errorMessage = "Only the OLTP table is supported";
            return false;
        }
        return true;
    }

    void RaiseIssue(const NYql::TIssue& issue) override {
        Issues.AddIssue(issue);
    }

    bool ExtractRows(TString&) override {
        return true;
    }

    bool ExtractBatch(TString& errorMessage) override {
        errorMessage = "Not supported";
        return false;
    }

    TConclusion<TVector<std::pair<TString, Ydb::Type>>> GetRequestColumns() const override {
        return *ColumnTypes;
    }

private:
    const TActorId Sender;
    const TString Database;
    const TString Table;
    const std::shared_ptr<const TVector<std::pair<TString, Ydb::Type>>> ColumnTypes;
    const ui64 Cookie;

    NYql::TIssues Issues;
};

IActor* CreateUploadRowsInternal(const TActorId& sender,
    const TString& database,
    const TString& table,
    std::shared_ptr<const TVector<std::pair<TString, Ydb::Type>>> types,
    std::shared_ptr<const TVector<std::pair<TSerializedCellVec, TString>>> rows,
    EUploadRowsMode mode,
    bool writeToPrivateTable,
    bool writeToIndexImplTable,
    bool disableChangeCollection,
    ui64 cookie,
    TBackoff backoff,
    const NKikimrTxDataShard::TIndexBuildUploadFence* indexBuildUploadFence)
{
    return new TUploadRowsInternal(sender,
        database,
        table,
        types,
        std::move(rows),
        NACLib::TUserContextBuilder().Build(),
        mode,
        writeToPrivateTable,
        writeToIndexImplTable,
        disableChangeCollection,
        cookie,
        backoff,
        indexBuildUploadFence);
}

IActor* CreateUploadColumnBuild(const TActorId& sender,
    const TString& database,
    const TString& table,
    std::shared_ptr<const TUploadTypes> types,
    std::shared_ptr<const TUploadRows> rows,
    TColumnBuildTarget target,
    ui64 cookie,
    TBackoff backoff,
    TIntrusivePtr<TUploadRowsRequestLimiter> requestLimiter)
{
    return new TUploadRowsInternal(sender,
        database,
        table,
        std::move(types),
        std::move(rows),
        NACLib::TUserContextBuilder().Build(),
        EUploadRowsMode::UpsertIfExists,
        true /*writeToPrivateTable*/,
        true /*writeToIndexImplTable*/,
        true /*disableChangeCollection*/,
        cookie,
        backoff,
        nullptr,
        target,
        std::move(requestLimiter));
}

} // namespace NTxProxy
} // namespace NKikimr
