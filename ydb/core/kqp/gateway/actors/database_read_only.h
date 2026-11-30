#pragma once

#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/library/actors/core/actor.h>

namespace NKikimr::NKqp {

// Client cancellation stops this waiter; the accepted transition lives in SchemeShard.
NActors::IActor* CreateDatabaseReadOnlyActor(const TString& database, const TString& path,
    bool readOnly, const TString& userToken,
    NThreading::TPromise<NYql::IKikimrGateway::TGenericResult> promise);

} // namespace NKikimr::NKqp
