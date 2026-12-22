#include "controls.h"
#include "dispatcher.h"

#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>
#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/async/timeout.h>

#include <util/string/builder.h>

#include <optional>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

std::optional<NSchemeShard::ETxType> FindTxType(ui32 value) {
    switch (value) {
#define TX_TYPE_CASE(name, number, ...) case number: return NSchemeShard::name;
        TX_STATE_TYPE_ENUM(TX_TYPE_CASE)
#undef TX_TYPE_CASE
    }
    return std::nullopt;
}

NActors::async<TResponse> HandleOnce(
    const ISchemeEventHandler& handler,
    const NKikimrScheme::TTxEvent& event,
    THandleContext ctx,
    TDuration timeout)
{
    auto response = co_await NActors::WithTimeout(timeout, handler.Handle(event, ctx));
    if (!response) {
        co_return TTimeout{TStringBuilder() << "The handler has not finished in " << timeout};
    }
    co_return std::move(*response);
}

}

TDispatcher::TDispatcher(const TSchemeEventControls& controls)
    : Controls(controls)
{
}

NActors::async<TResponse> TDispatcher::Handle(
    const NKikimrScheme::TTxEvent& event,
    const THandleContext& ctx) const
{
    const auto& handler = SelectHandler(event.GetTxType());
    const auto initialSettings = Controls.GetSettings();
    TBackoff backoff(initialSettings.RetryInitialDelay, initialSettings.RetryMaxDelay);

    for (ui64 attempt = 1; ; ++attempt) {
        const auto settings = Controls.GetSettings();
        THandleContext attemptCtx = ctx;
        attemptCtx.EventsBuffer = std::make_shared<TEventsBuffer>();

        auto response = co_await HandleOnce(handler, event, attemptCtx, settings.HandlerTimeout);
        if (std::holds_alternative<TOk>(response)) {
            for (auto& registered : attemptCtx.EventsBuffer->ExtractEvents()) {
                ctx.EventsBuffer->RegisterEvent(std::move(registered));
            }
            co_return response;
        }
        if (attempt >= settings.HandlerAttempts) {
            co_return response;
        }
        co_await NActors::AsyncSleepFor(backoff.Next());
    }
}

const ISchemeEventHandler& TDispatcher::SelectHandler(ui32 txType) const {
    const auto knownTxType = FindTxType(txType);
    if (!knownTxType) {
        return UnknownOperationHandler;
    }
    switch (*knownTxType) {
        case NSchemeShard::TxInvalid:
            return UnknownOperationHandler;
        case NSchemeShard::TxCreateResourcePool:
            return CreateResourcePoolHandler;
        case NSchemeShard::TxAlterResourcePool:
            return AlterResourcePoolHandler;
        case NSchemeShard::TxDropResourcePool:
            return DropResourcePoolHandler;
        case NSchemeShard::TxSplitTablePartition:
        case NSchemeShard::TxBackup:
        case NSchemeShard::TxCreateSubDomain:
        case NSchemeShard::TxDropSubDomain:
        case NSchemeShard::TxCreateRtmrVolume:
        case NSchemeShard::TxCreateBlockStoreVolume:
        case NSchemeShard::TxAlterBlockStoreVolume:
        case NSchemeShard::TxAssignBlockStoreVolume:
        case NSchemeShard::TxDropBlockStoreVolume:
        case NSchemeShard::TxCreateSolomonVolume:
        case NSchemeShard::TxDropSolomonVolume:
        case NSchemeShard::TxAlterSubDomain:
        case NSchemeShard::TxCreateTableIndex:
        case NSchemeShard::TxDropTableIndex:
        case NSchemeShard::TxCreateExtSubDomain:
        case NSchemeShard::TxMergeTablePartition:
        case NSchemeShard::TxAlterExtSubDomain:
        case NSchemeShard::TxForceDropExtSubDomain:
        case NSchemeShard::TxFillIndex:
        case NSchemeShard::TxUpgradeSubDomain:
        case NSchemeShard::TxUpgradeSubDomainDecision:
        case NSchemeShard::TxInitializeBuildIndex:
        case NSchemeShard::TxCreateLock:
        case NSchemeShard::TxAlterTableIndex:
        case NSchemeShard::TxFinalizeBuildIndex:
        case NSchemeShard::TxAlterSolomonVolume:
        case NSchemeShard::TxDropLock:
        case NSchemeShard::TxDropTableIndexAtMainTable:
        case NSchemeShard::TxCreateFileStore:
        case NSchemeShard::TxAlterFileStore:
        case NSchemeShard::TxDropFileStore:
        case NSchemeShard::TxRestore:
        case NSchemeShard::TxCreateCdcStream:
        case NSchemeShard::TxCreateCdcStreamAtTable:
        case NSchemeShard::TxAlterCdcStream:
        case NSchemeShard::TxAlterCdcStreamAtTable:
        case NSchemeShard::TxDropCdcStream:
        case NSchemeShard::TxDropCdcStreamAtTable:
        case NSchemeShard::TxCreateReplication:
        case NSchemeShard::TxAlterReplication:
        case NSchemeShard::TxDropReplicationCascade:
        case NSchemeShard::TxCreateBlobDepot:
        case NSchemeShard::TxAlterBlobDepot:
        case NSchemeShard::TxDropBlobDepot:
        case NSchemeShard::TxAllocatePQ:
        case NSchemeShard::TxCreateCdcStreamAtTableWithInitialScan:
        case NSchemeShard::TxAlterExtSubDomainCreateHive:
        case NSchemeShard::TxAlterCdcStreamAtTableDropSnapshot:
        case NSchemeShard::TxDropCdcStreamAtTableDropSnapshot:
        case NSchemeShard::TxCopySequence:
        case NSchemeShard::TxDropReplication:
        case NSchemeShard::TxCreateContinuousBackup:
        case NSchemeShard::TxAlterContinuousBackup:
        case NSchemeShard::TxDropContinuousBackup:
        case NSchemeShard::TxRestoreIncrementalBackupAtTable:
        case NSchemeShard::TxCreateBackupCollection:
        case NSchemeShard::TxDropBackupCollection:
        case NSchemeShard::TxAlterBackupCollection:
        case NSchemeShard::TxMoveSequence:
        case NSchemeShard::TxCreateSysView:
        case NSchemeShard::TxDropSysView:
        case NSchemeShard::TxCreateLongIncrementalRestoreOp:
        case NSchemeShard::TxChangePathState:
        case NSchemeShard::TxRotateCdcStream:
        case NSchemeShard::TxRotateCdcStreamAtTable:
        case NSchemeShard::TxIncrementalRestoreFinalize:
        case NSchemeShard::TxCreateLongIncrementalBackupOp:
        case NSchemeShard::TxReadOnlyCopyColumnTable:
        case NSchemeShard::TxPrepareIndexValidation:
        case NSchemeShard::TxCreateFullBackupOp:
        case NSchemeShard::TxCreateTestShardSet:
        case NSchemeShard::TxDropTestShardSet:
        case NSchemeShard::TxPrepareVectorIndex:
            return IgnoreHandler;
        case NSchemeShard::TxMkDir:
        case NSchemeShard::TxCreateTable:
        case NSchemeShard::TxModifyACL:
        case NSchemeShard::TxCreatePQGroup:
        case NSchemeShard::TxAlterPQGroup:
        case NSchemeShard::TxAlterTable:
        case NSchemeShard::TxDropTable:
        case NSchemeShard::TxDropPQGroup:
        case NSchemeShard::TxRmDir:
        case NSchemeShard::TxCopyTable:
        case NSchemeShard::TxCreateKesus:
        case NSchemeShard::TxDropKesus:
        case NSchemeShard::TxForceDropSubDomain:
        case NSchemeShard::TxAlterKesus:
        case NSchemeShard::TxAlterUserAttributes:
        case NSchemeShard::TxCreateOlapStore:
        case NSchemeShard::TxAlterOlapStore:
        case NSchemeShard::TxDropOlapStore:
        case NSchemeShard::TxCreateColumnTable:
        case NSchemeShard::TxAlterColumnTable:
        case NSchemeShard::TxDropColumnTable:
        case NSchemeShard::TxMoveTable:
        case NSchemeShard::TxMoveTableIndex:
        case NSchemeShard::TxCreateSequence:
        case NSchemeShard::TxAlterSequence:
        case NSchemeShard::TxDropSequence:
        case NSchemeShard::TxUpdateMainTableOnIndexMove:
        case NSchemeShard::TxCreateExternalTable:
        case NSchemeShard::TxDropExternalTable:
        case NSchemeShard::TxAlterExternalTable:
        case NSchemeShard::TxCreateExternalDataSource:
        case NSchemeShard::TxDropExternalDataSource:
        case NSchemeShard::TxAlterExternalDataSource:
        case NSchemeShard::TxCreateView:
        case NSchemeShard::TxAlterView:
        case NSchemeShard::TxDropView:
        case NSchemeShard::TxCreateTransfer:
        case NSchemeShard::TxAlterTransfer:
        case NSchemeShard::TxDropTransfer:
        case NSchemeShard::TxDropTransferCascade:
        case NSchemeShard::TxCreateSecret:
        case NSchemeShard::TxAlterSecret:
        case NSchemeShard::TxDropSecret:
        case NSchemeShard::TxCreateStreamingQuery:
        case NSchemeShard::TxDropStreamingQuery:
        case NSchemeShard::TxAlterStreamingQuery:
        case NSchemeShard::TxTruncateTable:
        case NSchemeShard::TxCreateLocalIndex:
        case NSchemeShard::TxDropLocalIndex:
        case NSchemeShard::TxAlterLocalIndex:
        case NSchemeShard::TxMoveLocalIndex:
            return NotSupportedHandler;
    }
    return UnknownOperationHandler;
}

}
