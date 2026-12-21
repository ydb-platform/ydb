#include "binary_cdc.h"

#include <ydb/core/protos/change_exchange.pb.h>

namespace NKikimr::NBinaryCdc {

namespace {

struct TCells {
    TConstArrayRef<ui32> Tags;
    TStringBuf Data;

    explicit TCells(const NKikimrChangeExchange::TDataChange::TSerializedCells& cells)
        : Tags(cells.GetTags().data(), cells.TagsSize())
        , Data(cells.GetData())
    {}

    explicit TCells(const Ydb::Cdc::SerializedCells& cells)
        : Tags(cells.tags().data(), size_t(cells.tags_size()))
        , Data(cells.data())
    {}
};

ui64 AddImage(ui64 hash, ui32 field, TCells image) {
    return AddCells(Hash128to64({hash, field}), image.Tags, image.Data);
}

} // namespace

ui64 RowChecksum(ui64 layout, const NKikimrChangeExchange::TDataChange& change) {
    const TCells updates(change.HasReset() ? change.GetReset() : change.GetUpsert());
    auto hash = RowChecksum(layout, change.GetKey().GetData(), change.GetRowOperationCase(), updates.Tags, updates.Data);
    if (change.HasOldImage()) {
        hash = AddImage(hash, 2, TCells(change.GetOldImage()));
    }
    return change.HasNewImage() ? AddImage(hash, 3, TCells(change.GetNewImage())) : hash;
}

ui64 RowChecksum(ui64 layout, const Ydb::Cdc::DataChange& change) {
    const TCells updates(change.has_reset() ? change.reset() : change.upsert());
    auto hash = RowChecksum(layout, change.key().data(), change.row_operation_case(), updates.Tags, updates.Data);
    if (change.has_old_image()) {
        hash = AddImage(hash, 2, TCells(change.old_image()));
    }
    return change.has_new_image() ? AddImage(hash, 3, TCells(change.new_image())) : hash;
}

ui64 RecordChecksum(const Ydb::Cdc::ChangeRecord& record, ui64 rowChecksum) {
    const auto timestamp = Hash128to64({record.step(), record.tx_id()});
    const auto seed = Hash128to64({timestamp, record.kind_case()});
    if (record.has_schema_change()) {
        return CityHash64WithSeed(record.schema_change().SerializeAsString(), seed);
    }
    return Hash128to64({seed, rowChecksum});
}

} // namespace NKikimr::NBinaryCdc
