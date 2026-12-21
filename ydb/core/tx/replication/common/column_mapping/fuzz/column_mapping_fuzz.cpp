#include <ydb/core/tx/replication/common/column_mapping/column_mapping.h>

#include <util/generic/algorithm.h>
#include <util/string/cast.h>
#include <util/system/yassert.h>

using namespace NKikimr::NReplication;

namespace {

// The oracle models physical identities independently of the two descriptions.
// The first two columns are the composite key. Two value columns always remain
// available for permutations of equal-typed columns.
struct TBinding {
    TString Name;
    ui32 Source;
    ui32 Destination;
};

void CheckMapping(const TColumnMapping& mapping, const TVector<TBinding>& truth) {
    Y_ABORT_UNLESS(mapping.KeyTags.size() == 2 && mapping.Values.size() == truth.size() - 2);
    TVector<bool> seen(mapping.Values.size());
    for (size_t i = 0; i < truth.size(); ++i) {
        const auto& column = truth[i];
        if (i < 2) {
            Y_ABORT_UNLESS(mapping.KeyTags[i] == column.Source && !mapping.Values.contains(column.Source));
        } else {
            const auto* mapped = mapping.Values.FindPtr(column.Source);
            Y_ABORT_UNLESS(mapped && mapped->Tag == column.Destination);
            Y_ABORT_UNLESS(mapped->Ordinal < seen.size() && !seen[mapped->Ordinal]);
            seen[mapped->Ordinal] = true;
        }
    }
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const ui8* data, size_t size) {
    TVector<TBinding> truth = {{"k1", 2, 8}, {"k2", 4, 3}, {"a", 9, 7}, {"b", 6, 11}};
    ui32 nextSource = 10;
    ui32 nextDestination = 12;
    ui64 version = 1;
    TColumnMapping previous;
    for (size_t step = 0; step <= Min<size_t>(size, 64); ++step) {
        const ui8 op = step ? data[step - 1] : 0;
        const auto action = op & 15;
        if (action == 1 && truth.size() < 12) {
            truth.push_back({ToString(truth.size()), nextSource++, nextDestination++});
            ++version;
        } else if (action == 2 && truth.size() > 4) {
            truth.pop_back();
            ++version;
        }

        TColumnSchema src{version, {}, {"k1", "k2"}};
        TColumnSchema dst{version + 10, {}, {"k1", "k2"}};
        for (const auto& column : truth) {
            src.Columns.push_back({column.Source, column.Name, "String"});
            dst.Columns.push_back({column.Destination, column.Name, "String"});
        }

        // Inject a fault on either side. An invalid proposal must not modify
        // the last accepted map, even if a valid proposal follows immediately.
        auto& side = (op & 16) ? src : dst;
        const size_t i = (op >> 5) % side.Columns.size();
        const size_t j = (i + 1) % side.Columns.size();
        auto& a = side.Columns[i];
        auto& b = side.Columns[j];
        bool valid = false;
        switch (action) {
            case 0: case 1: case 2: valid = true; break;
            case 3: std::swap(a, b); valid = true; break;
            case 4: std::swap(a.Id, b.Id); break;
            case 5: std::swap(a.Name, b.Name); break;
            case 6: a.Name = b.Name; break;
            case 7: a.Id = b.Id; break;
            case 8: a.Id = 0; break;
            case 9: a.Type = "Utf8"; break;
            case 10: side.Columns.pop_back(); break;
            case 11: std::swap(side.PrimaryKey[0], side.PrimaryKey[1]); break;
            case 12: --side.Version; break;
            case 13: a.Id = 1000000000; ++side.Version; break;
            case 14:
                ++src.Version;
                ++dst.Version;
                src.Columns.push_back({nextSource - 1, "other", "String"});
                dst.Columns.push_back({nextDestination, "other", "String"});
                break;
            case 15:
                ++src.Version;
                ++dst.Version;
                src.Columns[i].Type = dst.Columns[i].Type = "Uint64";
                break;
        }
        auto result = BuildMapping(step ? &previous : nullptr, src, dst);
        Y_ABORT_UNLESS(valid == std::holds_alternative<TColumnMapping>(result));
        if (valid) {
            previous = std::get<TColumnMapping>(std::move(result));
        }
        CheckMapping(previous, truth);
    }
    return 0;
}
