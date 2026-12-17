#pragma once

#include "schemeshard_row_tier_provision.h"

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>

#include <util/generic/hash_set.h>

namespace NKikimr::NSchemeShard {

class TPath;
struct TProposeContext;

// A proposal can yield before its first persistent table change. The same
// request then goes through normal validation again with the verified pools.
struct TRowTierProvisioning {
    const THashSet<TString>* Ready = nullptr;
    TVector<TRowTierStorage> Pending;
    TPathId Target;
    bool Deferred = false;
};

bool PrepareRowExternalTiers(const TPath& table, NKikimrSchemeOp::TTableDescription& description,
    NKikimrSchemeOp::TPartitionConfig& config, TProposeContext& context, TString& error);

bool DeferRowTierProvisioning(TProposeContext& context);

bool CheckRowTierCopy(const TPath& source, const TPath& destination,
    const NKikimrSchemeOp::TPartitionConfig& config, const TProposeContext& context, TString& error);

TString ExternalTierName(const TString& sourcePath);

} // namespace NKikimr::NSchemeShard
