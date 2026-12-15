#pragma once

#include "../scan_common.h"

#include <ydb/core/base/events.h>
#include <ydb/core/protos/datashard_config.pb.h>
#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/tablet/resource_broker_reservation.h>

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
        EvContinueEvaluation,
    };

    struct TEvReady : TEventLocal<TEvReady, EvReady> {
        NResourceBroker::TResourceReservation Reservation;
        bool Success = false;
        NYql::TIssues Issues;
    };

    struct TInputRow {
        TSerializedCellVec Key;
        TSerializedCellVec Cells;
        ui64 ReadBytes = 0;
    };

    struct TOutputRow {
        TSerializedCellVec Key;
        TString Value;
        ui64 ReadBytes = 0;
    };

    struct TEvEvaluateBatch : TEventLocal<TEvEvaluateBatch, EvEvaluateBatch> {
        NResourceBroker::TResourceReservation Reservation;
        TVector<TInputRow> Rows;
    };

    struct TEvResultBatch : TEventLocal<TEvResultBatch, EvResultBatch> {
        NResourceBroker::TResourceReservation Reservation;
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
    ui64 tabletId, ui64 uploadBatchBytes, const TColumnsTags& tags, TVector<ui32>& scanTags);

}
