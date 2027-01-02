#include "private_events.h"
#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>

#include <util/string/join.h>

namespace NKikimr::NReplication::NController {

TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry::TAddEntry(
        TReplication::ETargetKind kind, const TReplication::ITarget::IConfig::TPtr& config)
    : Kind(kind)
    , Config(config)
{
}

TEvPrivate::TEvDiscoveryTargetsResult::TFailedEntry::TFailedEntry(const TString& srcPath, const NYdb::TStatus& error)
    : SrcPath(srcPath)
    , Error(error)
{
}

TEvPrivate::TEvDiscoveryTargetsResult::TEvDiscoveryTargetsResult(ui64 rid, TVector<TAddEntry>&& toAdd, TVector<ui64>&& toDel)
    : ReplicationId(rid)
    , ToAdd(std::move(toAdd))
    , ToDelete(std::move(toDel))
{
}

TEvPrivate::TEvDiscoveryTargetsResult::TEvDiscoveryTargetsResult(ui64 rid, TVector<TFailedEntry>&& failed)
    : ReplicationId(rid)
    , Failed(std::move(failed))
{
}

TString TEvPrivate::TEvDiscoveryTargetsResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
        << " ToAdd [" << JoinSeq(",", ToAdd) << "]"
        << " ToDelete [" << JoinSeq(",", ToDelete) << "]"
        << " Failed [" << JoinSeq(",", Failed) << "]"
    << " }";
}

bool TEvPrivate::TEvDiscoveryTargetsResult::IsSuccess() const {
    return Failed.empty();
}

TEvPrivate::TEvAssignStreamName::TEvAssignStreamName(ui64 rid, ui64 tid)
    : ReplicationId(rid)
    , TargetId(tid)
{
}

TString TEvPrivate::TEvAssignStreamName::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
        << " TargetId: " << TargetId
    << " }";
}

TEvPrivate::TEvCreateDstResult::TEvCreateDstResult(ui64 rid, ui64 tid, const TPathId& dstPathId, bool waitingImport)
    : TBase(rid, tid, NKikimrScheme::StatusSuccess)
    , DstPathId(dstPathId)
    , WaitingImport(waitingImport)
{
}

TEvPrivate::TEvCreateDstResult::TEvCreateDstResult(ui64 rid, ui64 tid,
        std::unique_ptr<NKikimrReplicationController::TCdcTarget> prepared)
    : TBase(rid, tid, NKikimrScheme::StatusSuccess)
    , CdcPrepared(std::move(prepared))
{
}

TEvPrivate::TEvCreateDstResult::TEvCreateDstResult(ui64 rid, ui64 tid,
        const TPathId& topicPathId, const TPathId& streamPathId)
    : TBase(rid, tid, NKikimrScheme::StatusSuccess)
    , DstPathId(topicPathId)
    , CdcStreamPathId(streamPathId)
{
}

TEvPrivate::TEvCreateDstResult::TEvCreateDstResult(ui64 rid, ui64 tid, NKikimrScheme::EStatus status, const TString& error,
        const TPathId& dstPathId)
    : TBase(rid, tid, status, error)
    , DstPathId(dstPathId)
{
}

TEvPrivate::TEvCreateDstResult::~TEvCreateDstResult() = default;

TString TEvPrivate::TEvCreateDstResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {" << ToStringBody()
        << " DstPathId: " << DstPathId
    << " }";
}

TEvPrivate::TEvDropDstResult::TEvDropDstResult(ui64 rid, ui64 tid, NKikimrScheme::EStatus status, const TString& error)
    : TBase(rid, tid, status, error)
{
}

TString TEvPrivate::TEvDropDstResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {" << ToStringBody() << " }";
}

TEvPrivate::TEvDropReplication::TEvDropReplication(ui64 rid)
    : ReplicationId(rid)
{
}

TString TEvPrivate::TEvDropReplication::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
    << " }";
}

TEvPrivate::TEvUpdateTenantNodes::TEvUpdateTenantNodes(const TString& tenant)
    : Tenant(tenant)
{
}

TString TEvPrivate::TEvUpdateTenantNodes::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " Tenant: " << Tenant
    << " }";
}

TEvPrivate::TResolveValueResult::TResolveValueResult(ui64 rid, const TString& value)
    : ReplicationId(rid)
    , Value(value)
    , Success(true)
{
}

TEvPrivate::TResolveValueResult::TResolveValueResult(ui64 rid, bool success, const TString& error)
    : ReplicationId(rid)
    , Success(success)
    , Error(error)
{
    Y_ABORT_UNLESS(!success);
}

TString TEvPrivate::TResolveValueResult::ToString() const {
    return TStringBuilder() << " {"
        << " ReplicationId: " << ReplicationId
        << " Success: " << Success
        << " Error: " << Error
    << " }";
}

bool TEvPrivate::TResolveValueResult::IsSuccess() const {
    return Success;
}

TString TEvPrivate::TEvResolveSecretResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << TResolveValueResult::ToString();
}

TEvPrivate::TEvResolveSecretsResult::TEvResolveSecretsResult(ui64 rid, TVector<TString>&& values)
    : ReplicationId(rid)
    , Values(std::move(values))
    , Success(true)
{
}

TEvPrivate::TEvResolveSecretsResult::TEvResolveSecretsResult(ui64 rid, bool success, const TString& error)
    : ReplicationId(rid)
    , Success(success)
    , Error(error)
{
    Y_ABORT_UNLESS(!success);
}

bool TEvPrivate::TEvResolveSecretsResult::IsSuccess() const {
    return Success;
}

TString TEvPrivate::TEvResolveSecretsResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
        << " Secrets: " << Values.size()
        << " Success: " << Success
        << " Error: " << Error
    << " }";
}

TEvPrivate::TEvResolveBootstrapStorageResult::TEvResolveBootstrapStorageResult(ui64 rid,
        TBootstrapStorage&& storage, const TString& accessKeyIdSecretName,
        const TString& secretAccessKeySecretName)
    : ReplicationId(rid)
    , Storage(std::move(storage))
    , AccessKeyIdSecretName(accessKeyIdSecretName)
    , SecretAccessKeySecretName(secretAccessKeySecretName)
    , Success(true)
    , LocationResolved(true)
{
}

TEvPrivate::TEvResolveBootstrapStorageResult::TEvResolveBootstrapStorageResult(ui64 rid,
        const TString& error, const std::optional<TBootstrapStorage>& location)
    : ReplicationId(rid)
    , Storage(location.value_or(TBootstrapStorage()))
    , Success(false)
    , Error(error)
    , LocationResolved(location.has_value())
{
}

bool TEvPrivate::TEvResolveBootstrapStorageResult::IsSuccess() const {
    return Success;
}

TString TEvPrivate::TEvResolveBootstrapStorageResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
        << " Bucket: " << Storage.Bucket
        << " Success: " << Success
        << " Error: " << Error
    << " }";
}

TEvPrivate::TEvBootstrapMarkerVerified::TEvBootstrapMarkerVerified(ui64 rid, const TString& error)
    : ReplicationId(rid)
    , Error(error)
{
}

bool TEvPrivate::TEvBootstrapMarkerVerified::IsSuccess() const {
    return !Error;
}

TString TEvPrivate::TEvBootstrapMarkerVerified::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
        << " Error: " << Error
    << " }";
}

TEvPrivate::TEvBootstrapProgress::TEvBootstrapProgress(ui64 rid,
        TReplication::EBootstrapPhase phase, const TString& prefix, ui64 exportId, ui64 importId, bool released,
        const std::optional<TString>& importOwner)
    : ReplicationId(rid)
    , Phase(phase)
    , Prefix(prefix)
    , ExportId(exportId)
    , ImportId(importId)
    , Released(released)
    , ImportOwner(importOwner)
{
}

TEvPrivate::TEvBootstrapProgress::TEvBootstrapProgress(ui64 rid, const TString& error, bool released,
        TVector<std::pair<ui64, TPathId>>&& destinations)
    : ReplicationId(rid)
    , Phase(TReplication::EBootstrapPhase::None)
    , ExportId(0)
    , ImportId(0)
    , Error(error)
    , Released(released)
    , Destinations(std::move(destinations))
{
}

TEvPrivate::TEvBootstrapProgress* TEvPrivate::TEvBootstrapProgress::Failure(ui64 rid,
        const TString& error, bool released, TVector<std::pair<ui64, TPathId>>&& destinations)
{
    return new TEvBootstrapProgress(rid, error, released, std::move(destinations));
}

TString TEvPrivate::TEvBootstrapProgress::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
        << " Phase: " << static_cast<ui32>(Phase)
        << " Prefix: " << Prefix
        << " ExportId: " << ExportId
        << " ImportId: " << ImportId
        << " Error: " << Error
        << " Released: " << Released
        << " ImportOwner: " << ImportOwner.value_or("<unknown>")
    << " }";
}

TEvPrivate::TEvBootstrapReleased::TEvBootstrapReleased(ui64 rid, ui64 exportId, ui64 importId,
        const TString& error, TVector<std::pair<ui64, TPathId>>&& destinations)
    : ReplicationId(rid)
    , ExportId(exportId)
    , ImportId(importId)
    , Error(error)
    , Destinations(std::move(destinations))
{
}

TString TEvPrivate::TEvBootstrapReleased::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
        << " ExportId: " << ExportId
        << " ImportId: " << ImportId
        << " Error: " << Error
        << " Destinations: " << Destinations.size()
    << " }";
}

TString TEvPrivate::TEvResolveResourceIdResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << TResolveValueResult::ToString();
}

TEvPrivate::TEvAlterDstResult::TEvAlterDstResult(ui64 rid, ui64 tid, NKikimrScheme::EStatus status, const TString& error)
    : TBase(rid, tid, status, error)
{
}

TString TEvPrivate::TEvAlterDstResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {" << ToStringBody() << " }";
}

TEvPrivate::TEvSchemaChangeDstAlterResult::TEvSchemaChangeDstAlterResult(
        ui64 rid, ui64 tid, ui64 dstAlterTxId, NKikimrScheme::EStatus status, const TString& error)
    : TBase(rid, tid, status, error)
    , DstAlterTxId(dstAlterTxId)
{
}

TString TEvPrivate::TEvSchemaChangeDstAlterResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {" << ToStringBody()
        << " DstAlterTxId: " << DstAlterTxId
    << " }";
}

TEvPrivate::TEvSchemaChangeDstAlterTxId::TEvSchemaChangeDstAlterTxId(ui64 rid, ui64 tid, ui64 txId)
    : ReplicationId(rid)
    , TargetId(tid)
    , TxId(txId)
{
}

TString TEvPrivate::TEvSchemaChangeDstAlterTxId::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
       << " ReplicationId: " << ReplicationId
       << " TargetId: " << TargetId
       << " TxId: " << TxId
       << " ReplacedTxId: " << ReplacedTxId
       << " BuildIndex: " << BuildIndex
    << " }";
}

TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved::TEvSchemaChangeDstAlterTxIdSaved(ui64 txId)
    : TxId(txId)
{
}

TString TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
       << " TxId: " << TxId
    << " }";
}

TEvPrivate::TEvResumeDeferredAlter::TEvResumeDeferredAlter(ui64 rid)
    : ReplicationId(rid)
{
}

TString TEvPrivate::TEvResumeDeferredAlter::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
       << " ReplicationId: " << ReplicationId
    << " }";
}

TEvPrivate::TEvRunSchemaSyncRound::TEvRunSchemaSyncRound(ui64 rid, bool request, bool heldRecheck)
    : ReplicationId(rid)
    , Request(request)
    , HeldRecheck(heldRecheck)
{
}

TString TEvPrivate::TEvRunSchemaSyncRound::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
       << " ReplicationId: " << ReplicationId
       << " Request: " << Request
       << " HeldRecheck: " << HeldRecheck
    << " }";
}

TEvPrivate::TEvRemoveWorker::TEvRemoveWorker(ui64 rid, ui64 tid, ui64 wid)
    : Id(rid, tid, wid)
{
}

TEvPrivate::TEvCompleteWorkerSet::TEvCompleteWorkerSet(ui64 rid, ui64 tid)
    : ReplicationId(rid)
    , TargetId(tid)
{
}

TString TEvPrivate::TEvCompleteWorkerSet::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
        << " TargetId: " << TargetId
    << " }";
}

TString TEvPrivate::TEvRemoveWorker::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " Id: " << Id
    << " }";
}

TEvPrivate::TEvDescribeTargetsResult::TEvDescribeTargetsResult(const TActorId& sender, ui64 rid, ui64 revision,
        std::optional<ui64> cursor, std::shared_ptr<const TResult> result, bool partial)
    : Sender(sender)
    , ReplicationId(rid)
    , Revision(revision)
    , Cursor(cursor)
    , Result(std::move(result))
    , Partial(partial)
{
}

TString TEvPrivate::TEvDescribeTargetsResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
        << " Partial: " << Partial
    << " }";
}

TEvPrivate::TEvJoinTargetDescriber::TEvJoinTargetDescriber(const TActorId& waiter, TInstant deadline)
    : Waiter(waiter)
    , Deadline(deadline)
{
}

TEvPrivate::TEvSchemaRoundResult::TEvSchemaRoundResult(ui64 rid, ui64 roundId)
    : ReplicationId(rid)
    , RoundId(roundId)
{
}

TEvPrivate::TEvSchemaRoundResult::TEvSchemaRoundResult(ui64 rid, ui64 roundId, const TString& error)
    : ReplicationId(rid)
    , RoundId(roundId)
    , Success(false)
    , Error(error)
{
}

TString TEvPrivate::TEvSchemaRoundResult::ToString() const {
    auto out = TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
        << " RoundId: " << RoundId
        << " Success: " << Success
        << " Error: " << Error
        << " Objects [" << JoinSeq(", ", Objects) << "]"
        << " ListedDirs: " << ListedDirs.size()
        << " Absent [" << JoinSeq(", ", Absent) << "]"
        << " NotReplicatedObjects [" << JoinSeq(",", NotReplicatedObjects) << "]"
        << " Walked: " << Walked
        << " SourceDatabaseIdentity: " << SourceDatabaseIdentity
        << " SourceMismatch: " << SourceMismatch
    << " }";
    return out;
}

}

Y_DECLARE_OUT_SPEC(, NKikimr::NReplication::NController::TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry, stream, value) {
    stream << value.Config->GetSrcPath() << " (" << value.Kind << ")";
}

Y_DECLARE_OUT_SPEC(, NKikimr::NReplication::NController::TEvPrivate::TEvSchemaRoundResult::TSeenObject, stream, value) {
    stream << value.SrcPath << " (" << value.Kind << ", " << value.Identity << (value.Finished ? "" : ", unfinished")
        << ", targets: " << value.Targets.size() << (value.Issue ? ", issue: " + value.Issue : TString()) << ")";
}

Y_DECLARE_OUT_SPEC(, NKikimr::NReplication::NController::TEvPrivate::TEvSchemaRoundResult::TGoneCheck, stream, value) {
    stream << value.SrcPath << (value.Gone ? " (gone)" : "");
}

Y_DECLARE_OUT_SPEC(, NKikimr::NReplication::NController::TEvPrivate::TEvDiscoveryTargetsResult::TFailedEntry, stream, value) {
    stream << value.SrcPath << ": " << value.Error.GetStatus() << " (";
    value.Error.GetIssues().PrintTo(stream, true);
    stream << ")";
}
