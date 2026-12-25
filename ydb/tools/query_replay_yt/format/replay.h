#pragma once

#include <ydb/core/protos/kqp.pb.h>
#include <ydb/public/api/protos/ydb_value.pb.h>
#include <ydb/core/protos/kqp_replay.pb.h>
#include <library/cpp/yson/node/node.h>

namespace NQueryReplay {

using NKikimrKqp::TQueryReplay;

// Both input paths return the current representation, including for JSON logs.
TQueryReplay DecodeMessage(TStringBuf data);
TQueryReplay DecodeRow(const NYT::TNode& row);

// Keep the failure table's existing string columns for downstream consumers.
NYT::TNode MakeOutputRow(const NYT::TNode& source, const TQueryReplay& replay);

} // namespace NQueryReplay
