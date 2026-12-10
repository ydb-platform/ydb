#pragma once

#include <ydb/core/base/events.h>
#include <ydb/core/protos/datashard_config.pb.h>
#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/scheme/scheme_tablecell.h>

#include <ydb/library/actors/core/actor.h>
#include <yql/essentials/public/issue/yql_issue.h>

namespace NKikimr::NDataShard {

struct TUserTable;

struct TEvGeneratedColumn {
    enum EEv {
        EvReady = EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 32,
        EvEvaluateBatch,
        EvResultBatch,
        EvResultAck,
    };

    struct TEvReady : TEventLocal<TEvReady, EvReady> {
        bool Success = false;
        NYql::TIssues Issues;
    };

    struct TInputRow {
        TSerializedCellVec Key;
        TSerializedCellVec Cells;
    };

    struct TOutputRow {
        TSerializedCellVec Key;
        TString Value;
    };

    struct TEvEvaluateBatch : TEventLocal<TEvEvaluateBatch, EvEvaluateBatch> {
        TVector<TInputRow> Rows;
    };

    struct TEvResultBatch : TEventLocal<TEvResultBatch, EvResultBatch> {
        TVector<TOutputRow> Rows;
        NYql::TIssues Issues;
        bool HasMore = false;
    };

    struct TEvResultAck : TEventLocal<TEvResultAck, EvResultAck> {};
};

IActor* CreateGeneratedColumnWorker(const TUserTable& table,
    const NKikimrIndexBuilder::TColumnBuildSetting& column, const NKikimrConfig::TGeneratedColumnBuildConfig& config,
    TVector<ui32>& scanTags);

}
