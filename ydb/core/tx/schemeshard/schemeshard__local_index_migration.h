#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/schemeshard/schemeshard_identificators.h>
#include <ydb/library/actors/core/actor.h>

#include <ydb/core/util/backoff.h>

#include <variant>

namespace NKikimr::NSchemeShard {

class TSchemeShard;

struct TLocalIndexMigrationItem {
    struct TColumnTableIndex {
        TPathId TablePathId;
        ui32 Id;
        TString Name;
    };

    TString WorkingDir;
    // TColumnTableIndex identifies an existing ColumnShard index for registration with a schema version precondition.
    // TIndexCreationConfig describes the scheme object to register for an existing DataShard index via ESchemeOpAlterTable.
    std::variant<TColumnTableIndex, NKikimrSchemeOp::TIndexCreationConfig> Index;
    TBackoff Backoff{10};

    const TString& GetIndexName() const;
    TString DebugString() const;
};

THolder<NActors::IActor> CreateLocalIndexMigrator(TTabletId selfTabletId, NActors::TActorId selfActorId,
                                                  TSchemeShard* schemeshard,
                                                  TVector<TLocalIndexMigrationItem>&& items);

} // namespace NKikimr::NSchemeShard
