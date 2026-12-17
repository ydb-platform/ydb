#pragma once

#include "../scan_common.h"

#include <ydb/core/base/events.h>
#include <ydb/core/protos/datashard_config.pb.h>
#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/base/shared_quota.h>

#include <ydb/library/actors/core/actor.h>
#include <yql/essentials/public/issue/yql_issue.h>

namespace NKikimr::NDataShard {

struct TUserTable;

// Returns false if any reservation component or total overflows.
bool TryCalculateGeneratedColumnReservation(ui64 bytecode, ui64 program, ui64 input,
    ui64 result, ui64 upload, ui64& memory);

struct TEvGeneratedColumn {
    enum EEv {
        EvReady = EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 32,
        EvEvaluateBatch,
        EvResultBatch,
        EvResultAck,
        EvContinueEvaluation,
    };

    struct TEvReady : TEventLocal<TEvReady, EvReady> {
        bool Success = false;
        NYql::TIssues Issues;
    };

    struct TInputRow {
        TSerializedCellVec Key;
        // Decode into one worker scratch vector, avoiding a TCell array per queued row.
        TString Cells;
        ui64 ReadBytes = 0;
    };

    struct TOutputRow {
        TSerializedCellVec Key;
        TString Value;
        ui64 ReadBytes = 0;
    };

    struct TEvEvaluateBatch : TEventLocal<TEvEvaluateBatch, EvEvaluateBatch> {
        TIntrusivePtr<TSharedQuotaLease> MemoryLease;
        TVector<TInputRow> Rows;
    };

    struct TEvResultBatch : TEventLocal<TEvResultBatch, EvResultBatch> {
        TIntrusivePtr<TSharedQuotaLease> MemoryLease;
        TVector<TOutputRow> Rows;
        ui64 ResultBytes = 0;
        NYql::TIssues Issues;
        bool HasMore = false;
    };

    struct TEvResultAck : TEventLocal<TEvResultAck, EvResultAck> {};
    struct TEvContinueEvaluation : TEventLocal<TEvContinueEvaluation, EvContinueEvaluation> {};
};

IActor* CreateGeneratedColumnWorker(const TUserTable& table,
    const NKikimrIndexBuilder::TColumnBuildSetting& column, const NKikimrConfig::TGeneratedColumnBuildConfig& config,
    const TColumnsTags& tags, TVector<ui32>& scanTags);

// The worker must be returned by CreateGeneratedColumnWorker and still unregistered.
void SetGeneratedColumnWorkerMemoryLease(IActor& worker, TIntrusivePtr<TSharedQuotaLease> memoryLease);

}
