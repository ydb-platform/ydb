#pragma once

#include "schemeshard_impl.h"

namespace NKikimr::NSchemeShard {

NKikimrSchemeOp::TBackupTask* FindTableBackupSettings(TSchemeShard* ss, const TPathId& pathId);
NKikimrSchemeOp::TBackupTask& GetTableBackupSettings(TSchemeShard* ss, const TPathId& pathId);

bool ParseTableSchemeSnapshotField(const TString& data, google::protobuf::Message& message);

bool IsIndexReadyForExport(const TSchemeShard* ss, const TPathId& tablePathId, const TPathId& indexPathId, TStringBuf indexName);

void FilterExportIndexes(const TSchemeShard* ss, const TPathId& tablePathId, NKikimrSchemeOp::TTableDescription& table, bool includeIndexData);

bool MakeTableSchemeSnapshot(TSchemeShard* self, const TActorContext& ctx, const TPathId& sourcePathId, bool includeIndexData,
    NKikimrSchemeOp::TBackupTask& snapshot, TString& error);

} // namespace NKikimr::NSchemeShard
