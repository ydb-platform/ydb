#include "tx_completion_log_proto.h"

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>

namespace NKikimr::NSchemeShard {

namespace {

void SerializePath(const TTxCompletionPath& source, NKikimrScheme::TCompletedTxPath& target) {
    if (source.PathId) {
        source.PathId.ToProto(target.MutablePathId());
    }
    if (!source.Path.empty()) {
        target.SetPath(source.Path);
    }
    target.SetVersion(source.Version);
}

TTxCompletionPath ParsePath(const NKikimrScheme::TCompletedTxPath& proto) {
    TTxCompletionPath path;
    if (proto.HasPathId()) {
        path.PathId = TPathId::FromProto(proto.GetPathId());
    }
    path.Path = proto.GetPath();
    path.Version = proto.GetVersion();
    return path;
}

}

NKikimrScheme::TCompletedTx TTxCompletionProtoConverter::SerializeRecord(const TTxCompletionRecord& record) {
    NKikimrScheme::TCompletedTx proto;
    proto.SetSeqNo(record.SeqNo);
    proto.SetTxId(ui64(record.TxId));
    if (record.PlanStep != InvalidStepId) {
        proto.SetPlanStep(ui64(record.PlanStep));
    }
    proto.SetTxType(static_cast<ui32>(record.TxType));
    if (record.OperationType) {
        proto.SetOperationType(*record.OperationType);
    }
    SerializePath(record.Target, *proto.MutableTarget());
    if (record.Source) {
        SerializePath(*record.Source, *proto.MutableSource());
    }
    proto.SetCreatedAtUs(record.CreatedAtUs);
    return proto;
}

std::pair<std::optional<TTxCompletionRecord>, TString> TTxCompletionProtoConverter::ParseRecord(
    const NKikimrScheme::TCompletedTx& proto)
{
    if (!proto.HasSeqNo() || proto.GetSeqNo() == 0) {
        return {std::nullopt, "missing or zero SeqNo in TCompletedTx"};
    }
    if (!proto.HasTxId()) {
        return {std::nullopt, "missing TxId in TCompletedTx"};
    }

    TTxCompletionRecord record;
    record.SeqNo = proto.GetSeqNo();
    record.TxId = TTxId(proto.GetTxId());
    if (proto.HasPlanStep() && proto.GetPlanStep() != 0) {
        record.PlanStep = TStepId(proto.GetPlanStep());
    }
    record.TxType = static_cast<ETxType>(proto.GetTxType());
    if (proto.HasOperationType()) {
        record.OperationType = proto.GetOperationType();
    }
    if (proto.HasTarget()) {
        record.Target = ParsePath(proto.GetTarget());
    }
    if (proto.HasSource()) {
        record.Source = ParsePath(proto.GetSource());
    }
    record.CreatedAtUs = proto.GetCreatedAtUs();
    return {std::move(record), {}};
}

NKikimrScheme::TEvTxCompletionsBatch TTxCompletionProtoConverter::SerializeBatch(
    const TTxCompletionLog::TReadResult& readResult)
{
    NKikimrScheme::TEvTxCompletionsBatch proto;
    proto.SetTruncated(readResult.Truncated);
    proto.SetTruncatedUpToSeqNo(readResult.TruncatedUpToSeqNo);
    proto.SetLastSeqNo(readResult.LastSeqNo);
    for (const auto& item : readResult.Items) {
        *proto.AddItems() = SerializeRecord(item);
    }
    return proto;
}

}
