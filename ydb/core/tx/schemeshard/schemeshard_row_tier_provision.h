#pragma once

#include <ydb/core/base/defs.h>
#include <ydb/core/protos/s3_settings.pb.h>

#include <util/generic/vector.h>

#include <memory>

namespace NKikimr::NSchemeShard {

struct TRowTierStorage {
    // Both names must identify the same immutable destination across retries.
    TString PoolName;
    TString GroupName;
    TString HotPoolName;
    TString Database;
    NKikimrSchemeOp::TS3Settings Settings;
};

// Return the original proposal to the same SchemeShard incarnation for
// revalidation or error reporting, retaining its sender and cookie.
IActor* CreateRowTierProvisioner(TVector<TRowTierStorage> routes, std::unique_ptr<IEventHandle> request, TActorId schemeShard);

} // namespace NKikimr::NSchemeShard
