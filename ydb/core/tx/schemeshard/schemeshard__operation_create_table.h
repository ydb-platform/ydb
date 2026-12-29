#pragma once

#include "schemeshard__operation_part.h"

#include <optional>

namespace NKikimr::NSchemeShard {

bool ValidateReplicaImportTableSchema(TSchemeShard* ss, const TPath& destination, TTxTransaction tx, TString& error);

namespace NTableState {

struct TCreateTableError {
    NKikimrScheme::EStatus Status;
    TString Message;
};

std::optional<TCreateTableError> ValidateCreateTable(TSchemeShard* ss, const TPath& parentPath,
    const TTxTransaction& tx, const THashSet<TString>& localSequences, bool isIndexTable);

std::optional<NKikimrSchemeOp::TSequenceDescription> PrepareSequenceDescription(
    const NKikimrSchemeOp::TSequenceDescription& sequence, TString& error);

} // namespace NTableState

} // namespace NKikimr::NSchemeShard
