#include "read_start.h"

#include <ydb/core/formats/arrow/rows/view_v0.h>
#include <ydb/core/tx/columnshard/transactions/protos/tx_event.pb.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap::NTxInteractions {

std::shared_ptr<NKikimr::NOlap::NTxInteractions::ITxEvent> TEvReadStartWriter::DoBuildEvent() {
    return std::make_shared<TEvReadStart>(PathId, Schema, Filter);
}

bool TEvReadStart::DoDeserializeFromProto(const NKikimrColumnShardTxProto::TEvent& proto) {
    if (!proto.HasRead()) {
        YDB_LOG_ERROR("",
            {"error", "cannot_parse_TEvReadStart"},
            {"reason", "have not 'read' in proto"});
        return false;
    }
    Schema = NArrow::DeserializeSchema(proto.GetRead().GetSchema());
    if (!Schema) {
        YDB_LOG_ERROR("",
            {"error", "cannot_parse_TEvReadStart"},
            {"reason", "cannot_parse_schema"});
        return false;
    }
    Filter = TPKRangesFilter::BuildFromString(proto.GetRead().GetFilter(), Schema);
    if (!Filter) {
        YDB_LOG_ERROR("",
            {"error", "cannot_parse_TEvReadStart"},
            {"reason", "cannot_parse_filter"});
        return false;
    }
    return true;
}

void TEvReadStart::DoSerializeToProto(NKikimrColumnShardTxProto::TEvent& proto) const {
    YDB_LOG_VERIFY(!!Filter);
    YDB_LOG_VERIFY(!!Schema);
    *proto.MutableRead()->MutableFilter() = Filter->SerializeToString(Schema);
    *proto.MutableRead()->MutableSchema() = NArrow::SerializeSchema(*Schema);
}

template <class TAction>
void TEvReadStart::ForEachInterval(const TAction& action) const {
    if (Filter->HasPoints()) {
        // A full key [key, key] range gives From and To with the include state of Equal, built here without the predicate objects
        const auto& points = Filter->GetPointsVerified();
        YDB_LOG_VERIFY(points->num_columns() == Schema->num_fields());
        const auto pointSchema = std::make_shared<arrow::Schema>(Schema->fields());
        for (i64 i = 0; i < points->num_rows(); ++i) {
            const auto point = TIntervalPoint::Equal(NArrow::TSimpleRow(NArrow::TSimpleRowViewV0::BuildString(points, i), pointSchema));
            action(point, point);
        }
        return;
    }
    Filter->ForEachRange([&](const TPKRangeFilter& i) {
        action(TIntervalPoint::From(i.GetPredicateFrom(), Schema), TIntervalPoint::To(i.GetPredicateTo(), Schema));
        return true;
    });
}

void TEvReadStart::DoAddToInteraction(const ui64 lockId, TInteractionsContext& context) const {
    ForEachInterval([&](const TIntervalPoint& from, const TIntervalPoint& to) {
        context.AddInterval(lockId, PathId.InternalPathId, from, to);
    });
}

void TEvReadStart::DoRemoveFromInteraction(const ui64 lockId, TInteractionsContext& context) const {
    ForEachInterval([&](const TIntervalPoint& from, const TIntervalPoint& to) {
        context.RemoveInterval(lockId, PathId.InternalPathId, from, to);
    });
}

}   // namespace NKikimr::NOlap::NTxInteractions
