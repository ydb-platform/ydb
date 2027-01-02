#pragma once

#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/protos/kqp_replay.pb.h>
#include <ydb/core/protos/table_service_config.pb.h>
#include <ydb/public/api/protos/ydb_value.pb.h>
#include <library/cpp/yson/node/node.h>

namespace NQueryReplay {

using NKikimrKqp::TQueryReplay;

// Parse once on the client and send only the explicitly supplied fields to the mapper.
struct TReplayOverrides {
    NKikimrConfig::TFeatureFlags FeatureFlags;
    NKikimrConfig::TTableServiceConfig TableServiceConfig;

    void SetFeatureFlag(TStringBuf assignment);
    void SetTableServiceFlag(TStringBuf assignment);
    void ApplyTo(TQueryReplay& replay) const;

    void Save(IOutputStream* out) const;
    void Load(IInputStream* in);
};

// Both input paths return the current representation, including for JSON logs.
TQueryReplay DecodeMessage(TStringBuf data, const TReplayOverrides& overrides = {});
TQueryReplay DecodeRow(const NYT::TNode& row, const TReplayOverrides& overrides = {});

// Keep the failure table's existing string columns for downstream consumers.
NYT::TNode MakeOutputRow(const NYT::TNode& source, const TQueryReplay& replay);

} // namespace NQueryReplay
