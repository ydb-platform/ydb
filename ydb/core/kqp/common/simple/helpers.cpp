#include "helpers.h"

#include <ydb/core/protos/kqp_physical.pb.h>
#include <ydb/core/protos/kqp_table_sink.pb.h>

#include <google/protobuf/any.pb.h>

#include <util/generic/yexception.h>

namespace NKikimr::NKqp {

namespace {

template <class TVisitor>
void VisitInternalSinks(NKqpProto::TKqpPhyQuery& query, TVisitor visit) {
    for (auto& tx : *query.MutableTransactions()) {
        for (auto& stage : *tx.MutableStages()) {
            for (auto& sink : *stage.MutableSinks()) {
                if (sink.HasInternalSink()) {
                    visit(*sink.MutableInternalSink());
                }
            }
            for (auto& transform : *stage.MutableOutputTransforms()) {
                if (transform.HasInternalSink()) {
                    visit(*transform.MutableInternalSink());
                }
            }
        }
    }
}

} // namespace

// TODO(#60562): Remove when the last persisted legacy graph has been migrated or expired.
void DecodeLegacyInternalSinks(NKqpProto::TKqpPhyQuery& query) {
    VisitInternalSinks(query, [](NKqpProto::TKqpInternalSink& sink) {
        if (!sink.HasSettings()) {
            return;
        }
        if (!sink.HasTableSinkSettings() && !sink.HasTableTruncateSettings()) {
            const auto& legacy = sink.GetSettings();
            if (legacy.Is<NKikimrKqp::TKqpTableSinkSettings>()) {
                Y_ENSURE(legacy.UnpackTo(sink.MutableTableSinkSettings()), "Failed to unpack table sink settings");
            } else if (legacy.Is<NKikimrKqp::TKqpTableTruncateSettings>()) {
                Y_ENSURE(legacy.UnpackTo(sink.MutableTableTruncateSettings()), "Failed to unpack table truncate settings");
            } else {
                ythrow yexception() << "Unknown internal sink settings: " << legacy.type_url();
            }
        }
        sink.ClearSettings();
        sink.ClearType();
    });
}

// TODO(#60562): Remove after the production rollout, once rollback to a legacy reader is no longer supported.
void EncodeLegacyInternalSinks(NKikimrKqp::TQueryPhysicalGraph& graph) {
    if (!graph.HasPreparedQuery() || !graph.GetPreparedQuery().HasPhysicalQuery()) {
        return;
    }
    VisitInternalSinks(*graph.MutablePreparedQuery()->MutablePhysicalQuery(), [](NKqpProto::TKqpInternalSink& sink) {
        // These names are part of the legacy plan and DQ task formats.
        if (sink.HasTableSinkSettings()) {
            sink.SetType("KqpTableSink");
            Y_ENSURE(sink.MutableSettings()->PackFrom(sink.GetTableSinkSettings()));
            sink.ClearTableSinkSettings();
        } else if (sink.HasTableTruncateSettings()) {
            sink.SetType("KqpTableTruncateSink");
            Y_ENSURE(sink.MutableSettings()->PackFrom(sink.GetTableTruncateSettings()));
            sink.ClearTableTruncateSettings();
        }
    });
}

bool IsSqlQuery(const NKikimrKqp::EQueryType& queryType) {
    switch (queryType) {
        case NKikimrKqp::QUERY_TYPE_SQL_DML:
        case NKikimrKqp::QUERY_TYPE_SQL_DDL:
        case NKikimrKqp::QUERY_TYPE_SQL_SCRIPT:
        case NKikimrKqp::QUERY_TYPE_SQL_SCRIPT_STREAMING:
        case NKikimrKqp::QUERY_TYPE_SQL_SCAN:
        case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY:
        case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY:
        case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT:
            return true;

        default:
            break;
    }

    return false;
}

} // namespace NKikimr::NKqp
