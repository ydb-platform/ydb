#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/index/build_index_helpers.h>
#include <ydb/core/tx/schemeshard/index/build_index_tx_base.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BUILD_INDEX

namespace NKikimr::NSchemeShard {

using namespace NTabletFlatExecutor;

struct TSchemeShard::TIndexBuilder::TTxForget: public TSchemeShard::TIndexBuilder::TTxSimple<TEvIndexBuilder::TEvForgetRequest, TEvIndexBuilder::TEvForgetResponse> {
public:
    explicit TTxForget(TSelf* self, TEvIndexBuilder::TEvForgetRequest::TPtr& ev)
        : TTxSimple(self, TIndexBuildId(ev->Get()->Record.GetIndexBuildId()), ev, TXTYPE_FORGET_INDEX_BUILD)
    {}

    bool DoExecute(TTransactionContext& txc, const TActorContext&) override {
        const auto& record = Request->Get()->Record;
        YDB_LOG_NOTICE(LogPrefix << "DoExecute",
            {"record", record.ShortDebugString()},
        );

        Response = MakeHolder<TEvIndexBuilder::TEvForgetResponse>(record.GetTxId());
        TPath database = TPath::Resolve(record.GetDatabaseName(), Self);
        if (!database.IsResolved()) {
            return Reply(
                Ydb::StatusIds::NOT_FOUND,
                TStringBuilder() << "Database <" << record.GetDatabaseName() << "> not found"
            );
        }
        const TPathId domainPathId = database.GetPathIdForDomain();

        const auto* indexBuildInfoPtr = Self->IndexBuilds.FindPtr(BuildId);
        if (!indexBuildInfoPtr) {
            return Reply(
                Ydb::StatusIds::NOT_FOUND,
                TStringBuilder() << "Index build process with id <" << BuildId << "> not found"
            );
        }
        auto& indexBuildInfo = *indexBuildInfoPtr->get();
        if (indexBuildInfo.DomainPathId != domainPathId) {
            return Reply(
                Ydb::StatusIds::NOT_FOUND,
                TStringBuilder() << "Index build process with id <" << BuildId << "> not found in database <" << record.GetDatabaseName() << ">"
            );
        }

        if (!indexBuildInfo.IsFinished()) {
            return Reply(
                Ydb::StatusIds::PRECONDITION_FAILED,
                TStringBuilder() << "Index build process with id <" << BuildId << "> hasn't been finished yet"
            );
        }

        if (indexBuildInfo.GetProgressState() != indexBuildInfo.State) {
            return Reply(Ydb::StatusIds::PRECONDITION_FAILED, "GLOBAL SYNC rebuild cleanup is in progress");
        }

        NIceDb::TNiceDb db(txc.DB);
        if (indexBuildInfo.HasRebuildCleanupResources(*Self)) {
            const auto cleanupId = TTxId(record.GetTxId());
            if (!indexBuildInfo.IsCancelled() || indexBuildInfo.IsBroken || !cleanupId
                || Self->LockedPaths.contains(indexBuildInfo.TablePathId)) {
                return Reply(Ydb::StatusIds::PRECONDITION_FAILED, "GLOBAL SYNC rebuild still has cleanup resources");
            }

            indexBuildInfo.ApplyTxId = cleanupId;
            Self->PersistBuildIndexApplyTx(db, indexBuildInfo);
            Progress(BuildId);
            return Reply(Ydb::StatusIds::PRECONDITION_FAILED, "GLOBAL SYNC rebuild cleanup resumed, retry Forget after completion");
        }

        if (!Self->PersistBuildIndexForget(db, indexBuildInfo)) {
            return false;
        }

        EraseBuildInfo(indexBuildInfo);

        return Reply();
    }

    void DoComplete(const TActorContext&) override {}
};

ITransaction* TSchemeShard::CreateTxForget(TEvIndexBuilder::TEvForgetRequest::TPtr& ev) {
    return new TIndexBuilder::TTxForget(this, ev);
}

} // NKikimr::NSchemeShard

#undef YDB_LOG_THIS_FILE_COMPONENT
