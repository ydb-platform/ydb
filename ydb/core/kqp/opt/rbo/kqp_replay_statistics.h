#pragma once

#include <ydb/core/protos/kqp_replay.pb.h>

namespace NYql {
struct TTypeAnnotationContext;
}

namespace NKikimr::NKqp {

void SaveReplayStatistics(const NYql::TTypeAnnotationContext& types, NKikimrKqp::TReplayColumnStatistics& output);
void RestoreReplayStatistics(const NKikimrKqp::TReplayColumnStatistics& input, NYql::TTypeAnnotationContext& types);

} // namespace NKikimr::NKqp
