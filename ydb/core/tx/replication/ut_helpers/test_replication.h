#pragma once

#include "test_env.h"

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/replication/controller/public_events.h>
#include <ydb/core/tx/replication/service/service.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <atomic>
#include <functional>
#include <initializer_list>
#include <memory>

namespace NKikimr::NReplication::NTestHelpers {

using TTestEnv = TEnv<>;

struct TReplicationTestInfo {
    ui64 ControllerId = 0;
    TPathId PathId;
    NKikimrReplication::TReplicationConfig Config;
    ui32 Generation = 0;
};

TEvService::TEvSchemaChangeReport* MakeSchemaChangeReport(
    const TWorkerId& id, const NKikimrReplication::TSchemaChange& schema, bool applied = false, bool completed = false);

bool WaitFor(const std::function<bool()>& predicate, ui32 attempts = 50, TDuration delay = TDuration::MilliSeconds(100));

void CompleteSchemaChange(TTestEnv& env, ui64 controllerId, const TWorkerId& worker, const NKikimrReplication::TSchemaChange& schema);

void CreateSourceTable(TTestEnv& env, const TString& name, TMaybe<ui32> partitions = Nothing());

NYdb::NTable::TTableClient CreateTableClient(TTestEnv& env);

NKikimrMiniKQL::TResult ReadControllerQuery(TTestActorRuntime& runtime, ui64 controllerId, const TString& query);

NYdb::NTable::TSession CreateTableSession(TTestEnv& env, NYdb::NTable::TTableClient& client);

TReplicationTestInfo StartReplication(TTestEnv& env, int targetCount = 1, const TString& token = "root@builtin", bool globalConsistency = false,
    bool withIndex = false, NKikimrSchemeOp::EIndexType indexType = NKikimrSchemeOp::EIndexTypeGlobal, bool mockService = true,
    TMaybe<bool> initialScan = Nothing(), std::shared_ptr<std::atomic<ui32>> workerStarts = {}, TMaybe<ui32> sourcePartitions = Nothing(),
    TDuration commitInterval = TDuration::Seconds(10), bool twinDestinations = false);

void AttachWorkers(TTestEnv& env, ui64 controllerId, std::initializer_list<TWorkerId> workers,
    bool rowIndexHeartbeats = true);

ui32 ReadSchemaBarrierPhase(TTestEnv& env, ui64 controllerId, const TWorkerId& worker);

void WaitForAppliedSchemaBarrier(TTestEnv& env, ui64 controllerId, const TWorkerId& worker);

TWorkerId RegisterSecondWorkerAndCompleteSet(TTestEnv& env, ui64 controllerId, const TWorkerId& first);

TEvController::TEvDescribeReplicationResult::TPtr DescribeReplication(TTestEnv& env, const TReplicationTestInfo& info);

ui32 RestartController(TTestEnv& env, ui64 controllerId);

}   // namespace NKikimr::NReplication::NTestHelpers
