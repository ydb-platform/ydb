#include "private_events.h"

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

TEvPrivate::TEvCreateDstResult::TEvCreateDstResult(ui64 rid, ui64 tid, NKikimrScheme::EStatus status, const TString& error)
    : TBase(rid, tid, status, error)
{
}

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

TEvPrivate::TEvResolveTenantResult::TEvResolveTenantResult(ui64 rid, const TString& tenant)
    : ReplicationId(rid)
    , Tenant(tenant)
    , Success(true)
{
}

TEvPrivate::TEvResolveTenantResult::TEvResolveTenantResult(ui64 rid, bool success)
    : ReplicationId(rid)
    , Success(success)
{
}

TString TEvPrivate::TEvResolveTenantResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
        << " Tenant: " << Tenant
        << " Sucess: " << Success
    << " }";
}

bool TEvPrivate::TEvResolveTenantResult::IsSuccess() const {
    return Success;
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
{
}

TEvPrivate::TEvResolveBootstrapStorageResult::TEvResolveBootstrapStorageResult(ui64 rid,
        const TString& error)
    : ReplicationId(rid)
    , Success(false)
    , Error(error)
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
        TReplication::EBootstrapPhase phase, const TString& prefix, ui64 exportId, ui64 importId, bool released)
    : ReplicationId(rid)
    , Phase(phase)
    , Prefix(prefix)
    , ExportId(exportId)
    , ImportId(importId)
    , Released(released)
{
}

TEvPrivate::TEvBootstrapProgress::TEvBootstrapProgress(ui64 rid, const TString& error, bool released)
    : ReplicationId(rid)
    , Phase(TReplication::EBootstrapPhase::None)
    , ExportId(0)
    , ImportId(0)
    , Error(error)
    , Released(released)
{
}

TEvPrivate::TEvBootstrapProgress* TEvPrivate::TEvBootstrapProgress::Failure(ui64 rid,
        const TString& error, bool released)
{
    return new TEvBootstrapProgress(rid, error, released);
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

TEvPrivate::TEvDescribeTargetsResult::TEvDescribeTargetsResult(const TActorId& sender, ui64 rid, TResult&& result)
    : Sender(sender)
    , ReplicationId(rid)
    , Result(std::move(result))
{
}

TString TEvPrivate::TEvDescribeTargetsResult::ToString() const {
    return TStringBuilder() << ToStringHeader() << " {"
        << " ReplicationId: " << ReplicationId
    << " }";
}

}

Y_DECLARE_OUT_SPEC(, NKikimr::NReplication::NController::TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry, stream, value) {
    stream << value.Config->GetSrcPath() << " (" << value.Kind << ")";
}

Y_DECLARE_OUT_SPEC(, NKikimr::NReplication::NController::TEvPrivate::TEvDiscoveryTargetsResult::TFailedEntry, stream, value) {
    stream << value.SrcPath << ": " << value.Error.GetStatus() << " (";
    value.Error.GetIssues().PrintTo(stream, true);
    stream << ")";
}
