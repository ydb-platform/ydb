#pragma once

#include <ydb/core/kqp/opt/kqp_replay_histograms.h>

#include <ydb/core/protos/kqp_replay.pb.h>

namespace NYql {
struct TTypeAnnotationContext;
}

namespace NKikimr::NKqp {

void SaveReplayStatistics(const NYql::TTypeAnnotationContext& types, NKikimrKqp::TReplayColumnStatistics& output,
                          const TReplayHistograms& histograms);
void RestoreReplayStatistics(const NKikimrKqp::TReplayColumnStatistics& input, NYql::TTypeAnnotationContext& types,
                             TReplayHistograms* histograms = nullptr);

} // namespace NKikimr::NKqp
