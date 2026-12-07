#include "flat_dbase_apply.h"
#include "flat_tier_predicate.h"
#include "util_fmt_abort.h"
#include <ydb/core/tablet_flat/base/bloom_filter_defaults.h>

#include <ydb/core/base/localdb.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/scheme_types_proto.h>

#include <contrib/libs/zstd/include/zstd.h>

namespace NKikimr {
namespace NTable {

namespace {
    class TChanges {
    public:
        explicit operator bool() const {
            return Value;
        }

        TChanges& operator|=(bool value) {
            if (value) {
                Value = true;
            }
            return *this;
        }

    private:
        bool Value = false;
    };

    // No default case: the compiler warns (-Wswitch) about a new enum value until it is listed

    bool IsValid(NPage::ECodec codec) {
        switch (codec) {
            case NPage::ECodec::Plain:
            case NPage::ECodec::LZ4:
            case NPage::ECodec::ZSTD:
                return true;
        }
        return false;
    }

    bool IsValid(NPage::ECache cache) {
        switch (cache) {
            case NPage::ECache::None:
            case NPage::ECache::Once:
            case NPage::ECache::Ever:
                return true;
        }
        return false;
    }

    bool IsValid(NPage::ECacheMode cacheMode) {
        switch (cacheMode) {
            case NPage::ECacheMode::Regular:
            case NPage::ECacheMode::TryKeepInMemory:
                return true;
        }
        return false;
    }

    // Page settings of a family or a tier are checked before narrowing a proto value to the enum,
    // so that an out of range value is not truncated to a valid one
    template <typename TEnum>
    TEnum PageSettingFromProto(ui32 value, TStringBuf error) {
        const TEnum result = static_cast<TEnum>(value);
        Y_ENSURE(static_cast<ui32>(result) == value && IsValid(result), error << " " << value);
        return result;
    }

    NPage::ECodec CodecFromProto(ui32 value) {
        return PageSettingFromProto<NPage::ECodec>(value, "Invalid page encoding code value");
    }

    NPage::ECache CacheFromProto(ui32 value) {
        return PageSettingFromProto<NPage::ECache>(value, "Invalid pages cache policy value");
    }

    NPage::ECacheMode CacheModeFromProto(ui32 value) {
        return PageSettingFromProto<NPage::ECacheMode>(value, "Invalid cache mode value");
    }

    void ValidateTieringGenerations(const TTieringPolicy& tieringPolicy, const TCompactionPolicy& compactionPolicy) {
        THashSet<ui32> tiers;
        for (const ui32 tier : compactionPolicy.GetTierIds()) {
            tiers.insert(tier);
        }
        for (const auto& rule : tieringPolicy.Rules) {
            Y_ENSURE(tiers.contains(rule.TierId),
                "Tiering policy refers to tier " << rule.TierId << " that has no compaction generation");
        }
    }

    /**
     * Checks the dropped families and the tiering policy of a SetTable record
     * against the resulting families, policy and existing compaction generations,
     * so that an invalid record is rejected before it changes anything.
     * Returns the policy set by the record, if any.
     */
    std::optional<TTieringPolicy> ValidateTiering(const TScheme::TTableInfo& tableInfo, const TAlterRecord& delta) {
        // TAlter writes every change as a separate record, so a record never both sets and resets the policy
        Y_ENSURE(!delta.HasTieringPolicy() || !delta.GetResetTieringPolicy(),
            "Tiering policy is both set and reset in one record");

        // Tiers of the policy are families of the table
        THashSet<ui32> families;
        for (const auto& it : tableInfo.Families) {
            families.insert(it.first);
        }

        for (const ui32 family : delta.GetDropFamilies()) {
            Y_ENSURE(family != TColumn::LeaderFamily, "Cannot drop the leader family");
            for (const auto& [id, column] : tableInfo.Columns) {
                Y_ENSURE(column.Family != family, "Cannot drop family " << family << " of column " << id);
            }
            families.erase(family);
        }

        std::optional<TTieringPolicy> newPolicy;
        if (delta.HasTieringPolicy()) {
            newPolicy = TieringPolicyFromProto(delta.GetTieringPolicy());
            TTierPredicate::Validate(*newPolicy);

            const auto* column = tableInfo.Columns.FindPtr(newPolicy->ColumnTag);
            Y_ENSURE(column, "Tiering column " << newPolicy->ColumnTag << " does not exist");
            TTierPredicate::ValidateColumn(*newPolicy, column->PType);

            // Rules never target the default tier (checked by TTierPredicate::Validate)
            for (const auto& rule : newPolicy->Rules) {
                Y_ENSURE(families.contains(rule.TierId),
                    "Tiering policy refers to tier " << rule.TierId << " that is not a family of the table");
            }
            ValidateTieringGenerations(*newPolicy, *tableInfo.CompactionPolicy);
        } else if (tableInfo.TieringPolicy && !delta.GetResetTieringPolicy()) {
            for (const auto& rule : tableInfo.TieringPolicy->Rules) {
                Y_ENSURE(families.contains(rule.TierId),
                    "Cannot drop family " << rule.TierId << " used by the tiering policy as a tier");
            }
            ValidateTieringGenerations(*tableInfo.TieringPolicy, *tableInfo.CompactionPolicy);
        }

        for (const ui32 family : delta.GetDropFamilies()) {
            for (size_t index = 0; index < tableInfo.CompactionPolicy->Generations.size(); ++index) {
                Y_ENSURE(tableInfo.CompactionPolicy->Generations[index].TierId.value_or(0) != family,
                    "Cannot drop family " << family << " used by compaction generation " << index + 1);
            }
        }

        return newPolicy;
    }
}

TSchemeModifier::TSchemeModifier(TScheme &scheme, TSchemeRollbackState *rollbackState)
    : Scheme(scheme)
    , RollbackState(rollbackState)
{

}

bool TSchemeModifier::Apply(const TAlterRecord &delta)
{
    const auto table = delta.HasTableId() ? delta.GetTableId() : Max<ui32>();
    const auto action = delta.GetDeltaType();
    TChanges changes;

    if (action == TAlterRecord::AddTable) {
        changes |= AddTable(delta.GetTableName(), table);
    } else if (action == TAlterRecord::DropTable) {
        changes |= DropTable(table);
    } else if (action == TAlterRecord::AddColumn) {
        TCell null;

        if (delta.HasDefault()) {
            // the cell points into the proto's string; a copy would die at the end of this block
            const auto& raw = delta.GetDefault();

            null = TCell(raw.data(), raw.size());
        }

        std::optional<NKikimrProto::TTypeInfo> typeInfoProto;
        if (delta.HasColumnTypeInfo()) {
            typeInfoProto = delta.GetColumnTypeInfo();
        } else if (delta.GetColumnType() == NScheme::NTypeIds::Decimal) {
            // Migration from table with no decimal typeInfo
            typeInfoProto = NKikimr::NScheme::DefaultDecimalProto();
        }
        changes |= AddColumnWithTypeInfo(table, delta.GetColumnName(), delta.GetColumnId(),
            delta.GetColumnType(), typeInfoProto, delta.GetNotNull(), delta.GetIsSensitive(), null, delta.GetSetNotNullInProgress());
    } else if (action == TAlterRecord::DropColumn) {
        changes |= DropColumn(table, delta.GetColumnId());
    } else if (action == TAlterRecord::AddColumnToKey) {
        changes |= AddColumnToKey(table, delta.GetColumnId());
    } else if (action == TAlterRecord::AddFamily) {
        auto &tableInfo = *Table(table);
        if (!tableInfo.Families.contains(delta.GetFamilyId())) {
            PreserveTable(table);
            changes |= true;
        }
        auto &family = tableInfo.Families[delta.GetFamilyId()];

        const ui32 room = delta.GetRoomId();

        changes |= ChangeTableSetting(table, family.Room, room);

    } else if (action == TAlterRecord::SetFamily) {
        auto &tableInfo = *Table(table);
        if (!tableInfo.Families.contains(delta.GetFamilyId())) {
            PreserveTable(table);
            changes |= true;
        }
        auto &family = tableInfo.Families[delta.GetFamilyId()];

        auto codec = delta.HasCodec() ? CodecFromProto(delta.GetCodec()) : family.Codec;
        ui32 codecLevel = family.CodecLevel;
        if (delta.HasCodecLevel()) {
            codecLevel = delta.GetCodecLevel();
        } else if (delta.HasCodec()) {
            codecLevel = 1;
        }
        Y_ENSURE(codecLevel <= static_cast<ui32>(ZSTD_maxCLevel()), "Invalid page compression level " << codecLevel);
        Y_ENSURE(codec == NPage::ECodec::ZSTD || codecLevel == 1,
            "Compression level is only supported for ZSTD");

        // FIXME: for now these changes will affect old parts on boot only (see RequestInMemPagesForPartStore)
        bool ever = delta.HasInMemory() && delta.GetInMemory();
        auto cache = ever ? ECache::Ever : family.Cache;

        cache = delta.HasCache() ? CacheFromProto(delta.GetCache()) : cache;
        if (cache == ECache::Ever && delta.GetFamilyId() != 0) {
            for (const auto& generation : tableInfo.CompactionPolicy->Generations) {
                Y_ENSURE(generation.TierId.value_or(0) != delta.GetFamilyId(),
                    "Legacy in-memory cache is not supported for non-default tier " << delta.GetFamilyId());
            }
        }
        ui32 small = delta.HasSmall() ? delta.GetSmall() : family.Small;
        ui32 large = delta.HasLarge() ? delta.GetLarge() : family.Large;
        bool keyIndexInDescriptor = delta.HasKeyIndexInDescriptor() ? delta.GetKeyIndexInDescriptor() : family.KeyIndexInDescriptor;
        bool groupIndexesInDescriptor = delta.HasGroupIndexesInDescriptor() ? delta.GetGroupIndexesInDescriptor() : family.GroupIndexesInDescriptor;

        auto cacheMode = delta.HasCacheMode() ? CacheModeFromProto(delta.GetCacheMode()) : family.CacheMode;
        if (family.CacheMode != cacheMode) {
            ChangeTableSetting(table, tableInfo.PendingCacheModeChange, true);
        }

        if (family.Cache != cache && cache == ECache::Ever) {
            ChangeTableSetting(table, tableInfo.PendingCacheEnable, true);
        }
        changes |= ChangeTableSetting(table, family.Cache, cache);
        changes |= ChangeTableSetting(table, family.Codec, codec);
        changes |= ChangeTableSetting(table, family.CodecLevel, codecLevel);
        changes |= ChangeTableSetting(table, family.Small, small);
        changes |= ChangeTableSetting(table, family.Large, large);
        changes |= ChangeTableSetting(table, family.CacheMode, cacheMode);
        changes |= ChangeTableSetting(table, family.KeyIndexInDescriptor, keyIndexInDescriptor);
        changes |= ChangeTableSetting(table, family.GroupIndexesInDescriptor, groupIndexesInDescriptor);
    } else if (action == TAlterRecord::AddColumnToFamily) {
        changes |= AddColumnToFamily(table, delta.GetColumnId(), delta.GetFamilyId());
    } else if (action == TAlterRecord::SetRoom) {
        auto &tableInfo = *Table(table);
        if (!tableInfo.Rooms.contains(delta.GetRoomId())) {
            PreserveTable(table);
            changes |= true;
        }
        auto &room = tableInfo.Rooms[delta.GetRoomId()];

        ui8 main = delta.HasMain() ? delta.GetMain() : room.Main;
        TVector<ui8> blobs;
        if (delta.ExternalBlobsSize() > 0) {
            for (auto blob : delta.GetExternalBlobs()) {
                blobs.push_back(blob);
            }
        } else if (delta.HasBlobs()) {
            // Fallback to old format
            blobs = {static_cast<ui8>(delta.GetBlobs())};
        } else {
            blobs = room.Blobs;
        }
        ui8 outer = delta.HasOuter() ? delta.GetOuter() : room.Outer;

        changes |= ChangeTableSetting(table, room.Main, main);
        changes |= ChangeTableSetting(table, room.Blobs, blobs);
        changes |= ChangeTableSetting(table, room.Outer, outer);
    } else if (action == TAlterRecord::SetRedo) {
        const ui32 annex = delta.HasAnnex() ? delta.GetAnnex() : 0;

        changes |= ChangeRedoSetting(Scheme.Redo.Annex, annex);

    } else if (action == TAlterRecord::SetTable) {
        auto &tableInfo = *Table(table);

        // The policy set by the record, if any
        const std::optional<TTieringPolicy> tieringPolicy = ValidateTiering(tableInfo, delta);

        if (delta.HasByKeyFilter()) {
            // Legacy: convert ByKeyFilter bool to a prefix entry for full key
            using TPrefix = TScheme::TTableInfo::TByKeyFilterPrefix;
            ui32 keyCount = tableInfo.KeyColumns.size();
            auto prefixes = tableInfo.ByKeyFilterPrefixes;
            if (delta.GetByKeyFilter()) {
                auto it = std::lower_bound(prefixes.begin(), prefixes.end(), TPrefix{keyCount, 0});
                if (it == prefixes.end() || it->PrefixLength != keyCount) {
                    prefixes.insert(it, TPrefix{keyCount, DefaultBloomFilterFpp});
                }
            } else {
                auto it = std::lower_bound(prefixes.begin(), prefixes.end(), TPrefix{keyCount, 0});
                if (it != prefixes.end() && it->PrefixLength == keyCount) {
                    prefixes.erase(it);
                }
            }
            changes |= ChangeTableSetting(table, tableInfo.ByKeyFilterPrefixes, prefixes);
        }

        if (delta.ByKeyFilterPrefixesSize() > 0) {
            using TPrefix = TScheme::TTableInfo::TByKeyFilterPrefix;
            ui32 keyCount = tableInfo.KeyColumns.size();
            TMap<ui32, double> prefixMap;
            for (const auto& p : delta.GetByKeyFilterPrefixes()) {
                ui32 len = p.GetPrefixLength();
                if (len > 0) {
                    Y_ENSURE(len <= keyCount,
                        "Bloom filter prefix " << len << " exceeds key column count " << keyCount);
                    double fpp = p.HasFalsePositiveProbability() ? p.GetFalsePositiveProbability() : DefaultBloomFilterFpp;
                    Y_ENSURE(fpp > 0.0 && fpp < 1.0, "Bloom filter FalsePositiveProbability " << fpp << " out of range (0, 1)");
                    prefixMap[len] = fpp;
                }
            }
            TVector<TPrefix> prefixes;
            for (const auto& [len, fpp] : prefixMap) {
                prefixes.push_back(TPrefix{len, fpp});
            }
            changes |= ChangeTableSetting(table, tableInfo.ByKeyFilterPrefixes, prefixes);
        }

        if (delta.HasEraseCacheEnabled()) {
            bool enabled = delta.GetEraseCacheEnabled();
            changes |= ChangeTableSetting(table, tableInfo.EraseCacheEnabled, enabled);
            if (enabled) {
                ui32 minRows = delta.GetEraseCacheMinRows();
                ui32 maxBytes = delta.GetEraseCacheMaxBytes();
                changes |= ChangeTableSetting(table, tableInfo.EraseCacheMinRows, minRows);
                changes |= ChangeTableSetting(table, tableInfo.EraseCacheMaxBytes, maxBytes);
            }
        }

        if (delta.HasColdBorrow()) {
            bool enabled = delta.GetColdBorrow();
            changes |= ChangeTableSetting(table, tableInfo.ColdBorrow, enabled);
        }

        if (delta.HasSpecialTableType()) {
            ui32 type = delta.GetSpecialTableType();
            changes |= ChangeTableSetting(table, tableInfo.SpecialTableType, type);
        }

        // Tiering changes and dropped families are validated by ValidateTiering above
        if (tieringPolicy || delta.GetResetTieringPolicy()) {
            changes |= ChangeTableSetting(table, tableInfo.TieringPolicy, tieringPolicy);
        }

        for (const ui32 family : delta.GetDropFamilies()) {
            if (tableInfo.Families.contains(family)) {
                PreserveTable(table);
                tableInfo.Families.erase(family);
                changes |= true;
            }
        }

    } else if (action == TAlterRecord::UpdateExecutorInfo) {
        if (delta.HasExecutorCacheSize())
            changes |= SetExecutorCacheSize(delta.GetExecutorCacheSize());
        if (delta.HasExecutorAllowLogBatching())
            changes |= SetExecutorAllowLogBatching(delta.GetExecutorAllowLogBatching());
        if (delta.HasExecutorLogFlushPeriod())
            changes |= SetExecutorLogFlushPeriod(TDuration::MicroSeconds(delta.GetExecutorLogFlushPeriod()));
        if (delta.HasExecutorLimitInFlyTx())
            changes |= SetExecutorLimitInFlyTx(delta.GetExecutorLimitInFlyTx());
        if (delta.HasExecutorResourceProfile())
            changes |= SetExecutorResourceProfile(delta.GetExecutorResourceProfile());
        if (delta.HasExecutorLogFastCommitTactic())
            changes |= SetExecutorLogFastCommitTactic(delta.GetExecutorLogFastCommitTactic());
    } else if (action == TAlterRecord::SetCompactionPolicy) {
        changes |= SetCompactionPolicy(table, delta.GetCompactionPolicy());
    } else {
        Y_TABLET_ERROR("unknown scheme delta record type");
    }

    if (delta.HasTableId() && changes)
        Affects.insert(table);
    return bool(changes);
}

bool TSchemeModifier::AddColumnToFamily(ui32 tid, ui32 cid, ui32 family)
{
    auto* column = Scheme.GetColumnInfo(Table(tid), cid);
    Y_ENSURE(column);

    if (column->Family != family) {
        PreserveTable(tid);
        // FIXME: for now ECache::Ever setting will affect old parts on boot only (see RequestInMemPagesForPartStore)
        column->Family = family;
        return true;
    }

    return false;
}

bool TSchemeModifier::AddTable(const TString &name, ui32 id)
{
    auto it = Scheme.Tables.find(id);
    auto itName = Scheme.TableNames.find(name);

    // We verify id match when a table with this name already exists
    if (itName != Scheme.TableNames.end()) {
        auto describeFailure = [&]() -> TString {
            TStringBuilder out;
            out << "Table " << id << " '" << name << "'"
                << " conflicts with table " << itName->second << " '" << itName->first << "'";
            if (it != Scheme.Tables.end()) {
                out << " and table " << it->first << " '" << it->second.Name << "'";
            }
            return out;
        };
        Y_ENSURE(itName->second == id, describeFailure());
        // Sanity check that this table really exists
        Y_ENSURE(it != Scheme.Tables.end() && it->second.Name == name);
        return false;
    }

    PreserveTable(id);

    // We assume table is renamed when the same id already exists
    if (it != Scheme.Tables.end()) {
        Scheme.TableNames.erase(it->second.Name);
        it->second.Name = name;
        Scheme.TableNames.emplace(name, id);
        return true;
    }

    // Creating a new table
    auto pr = Scheme.Tables.emplace(id, TTable(name, id));
    Y_ENSURE(pr.second);
    it = pr.first;
    Scheme.TableNames.emplace(name, id);

    if (id >= 100) {
        // HACK: Force user tables to have some reasonable policy with multiple levels
        it->second.CompactionPolicy = NLocalDb::CreateDefaultUserTablePolicy();
    }

    return true;
}

bool TSchemeModifier::DropTable(ui32 id)
{
    auto it = Scheme.Tables.find(id);
    if (it != Scheme.Tables.end()) {
        PreserveTable(id);
        Scheme.TableNames.erase(it->second.Name);
        Scheme.Tables.erase(it);
        return true;
    }
    return false;
}

bool TSchemeModifier::AddColumn(ui32 tid, const TString &name, ui32 id, ui32 type, bool notNull, bool isSensitive, TCell null, bool setNotNullInProgress)
{
    Y_ENSURE(!NScheme::NTypeIds::IsParametrizedType(type));
    return AddColumnWithTypeInfo(tid, name, id, type, {}, notNull, isSensitive, null, setNotNullInProgress);
}

bool TSchemeModifier::AddColumnWithTypeInfo(ui32 tid, const TString &name, ui32 id, ui32 type,
        const std::optional<NKikimrProto::TTypeInfo>& typeInfoProto, bool notNull, bool isSensitive, TCell null, bool setNotNullInProgress)
{
    auto *table = Table(tid);

    auto it = table->Columns.find(id);
    auto itName = table->ColumnNames.find(name);

    NScheme::TTypeInfo typeInfo;
    TString pgTypeMod;
    Y_ENSURE((bool)typeInfoProto == NScheme::NTypeIds::IsParametrizedType(type));
    switch ((NScheme::TTypeId)type) {
    case NScheme::NTypeIds::Pg: {
        auto typeInfoMod = NScheme::TypeInfoModFromProtoColumnType(type, &*typeInfoProto);
        typeInfo = typeInfoMod.TypeInfo;
        pgTypeMod = typeInfoMod.TypeMod;
        break;
    }
    case NScheme::NTypeIds::Decimal: {
        auto typeInfoMod = NScheme::TypeInfoModFromProtoColumnType(type, &*typeInfoProto);
        typeInfo = typeInfoMod.TypeInfo;
        break;
    }
    default: {
        typeInfo = NScheme::TTypeInfo(type);
        break;
    }
    }

    // We verify ids and types match when column with the same name already exists
    if (itName != table->ColumnNames.end()) {
        auto describeFailure = [&]() -> TString {
            TStringBuilder out;
            out << "Table " << tid << " '" << table->Name << "'"
                << " adding column " << id << " '" << name << "'"
                << " conflicts with column " << itName->second << " '" << itName->first << "'";
            if (it != table->Columns.end()) {
                out << " and column " << it->first << " '" << it->second.Name << "'";
            }
            return out;
        };
        Y_ENSURE(itName->second == id, describeFailure());
        // Sanity check that this column exists and types match
        Y_ENSURE(it != table->Columns.end() && it->second.Name == name);
        Y_ENSURE(it->second.PType == typeInfo && it->second.PTypeMod == pgTypeMod,
            "Table " << tid << " '" << table->Name << "' column " << id << " '" << name
            << "' expected type " << NScheme::TypeName(typeInfo, pgTypeMod)
            << ", existing type " << NScheme::TypeName(it->second.PType, it->second.PTypeMod));

        bool changes = false;
        // We check if some properties have changed in the new scheme and update them if needed
        if (it->second.SetNotNullInProgress != setNotNullInProgress) {
            changes |= ChangeTableSetting(tid, it->second.SetNotNullInProgress, setNotNullInProgress);
        }
        if (it->second.IsSensitive != isSensitive) {
            changes |= ChangeTableSetting(tid, it->second.IsSensitive, isSensitive);
        }

        return changes;
    }

    PreserveTable(tid);

    // We assume column is renamed when the same id already exists
    if (it != table->Columns.end()) {
        Y_ENSURE(it->second.PType == typeInfo && it->second.PTypeMod == pgTypeMod,
            "Table " << tid << " '" << table->Name << "' column " << id << " '" << it->second.Name << "' renamed to '" << name << "'"
            << " with type " << NScheme::TypeName(typeInfo, pgTypeMod)
            << ", existing type " << NScheme::TypeName(it->second.PType, it->second.PTypeMod));
        table->ColumnNames.erase(it->second.Name);
        it->second.Name = name;
        table->ColumnNames.emplace(name, id);
        return true;
    }

    auto pr = table->Columns.emplace(id, TColumn(name, id, typeInfo, pgTypeMod, notNull, isSensitive, setNotNullInProgress));
    Y_ENSURE(pr.second);
    it = pr.first;
    table->ColumnNames.emplace(name, id);

    it->second.SetDefault(null);

    return true;
}

bool TSchemeModifier::DropColumn(ui32 tid, ui32 id)
{
    auto *table = Table(tid);
    auto it = table->Columns.find(id);
    if (it != table->Columns.end()) {
        Y_ENSURE(!table->TieringPolicy || table->TieringPolicy->ColumnTag != id,
            "Cannot drop column " << id << " used by the tiering policy");
        PreserveTable(tid);
        table->ColumnNames.erase(it->second.Name);
        table->Columns.erase(it);
        return true;
    }
    return false;
}

bool TSchemeModifier::AddColumnToKey(ui32 tid, ui32 columnId)
{
    auto *table = Table(tid);
    auto* column = Scheme.GetColumnInfo(table, columnId);
    Y_ENSURE(column);

    auto keyPos = std::find(table->KeyColumns.begin(), table->KeyColumns.end(), column->Id);
    if (keyPos == table->KeyColumns.end()) {
        PreserveTable(tid);
        column->KeyOrder = table->KeyColumns.size();
        table->KeyColumns.push_back(column->Id);
        return true;
    }
    return false;
}

bool TSchemeModifier::SetExecutorCacheSize(ui64 size)
{
    return ChangeExecutorSetting(Scheme.Executor.CacheSize, size);
}

bool TSchemeModifier::SetExecutorAllowLogBatching(bool allow)
{
    return ChangeExecutorSetting(Scheme.Executor.AllowLogBatching, allow);
}

bool TSchemeModifier::SetExecutorLogFastCommitTactic(bool allow)
{
    return ChangeExecutorSetting(Scheme.Executor.LogFastTactic, allow);
}

bool TSchemeModifier::SetExecutorLogFlushPeriod(TDuration delay)
{
    return ChangeExecutorSetting(Scheme.Executor.LogFlushPeriod, delay);
}

bool TSchemeModifier::SetExecutorLimitInFlyTx(ui32 limit)
{
    return ChangeExecutorSetting(Scheme.Executor.LimitInFlyTx, limit);
}

bool TSchemeModifier::SetExecutorResourceProfile(const TString &name)
{
    return ChangeExecutorSetting(Scheme.Executor.ResourceProfile, name);
}

bool TSchemeModifier::SetCompactionPolicy(ui32 tid, const NKikimrCompaction::TCompactionPolicy &proto)
{
    auto *table = Table(tid);
    TIntrusiveConstPtr<TCompactionPolicy> policy(new TCompactionPolicy(proto));
    TString err;
    Y_ENSURE(NLocalDb::ValidateCompactionPolicy(*policy, err), "Invalid compaction policy: " << err);
    for (size_t index = 0; index < policy->Generations.size(); ++index) {
        const ui32 tier = policy->Generations[index].TierId.value_or(0);
        Y_ENSURE(table->Families.contains(tier),
            "Compaction generation " << index + 1 << " refers to tier " << tier
                << " that is not a family of the table");
        Y_ENSURE(tier == 0 || table->Families.at(tier).Cache != ECache::Ever,
            "Legacy in-memory cache is not supported for non-default tier " << tier);
    }
    if (table->TieringPolicy) {
        ValidateTieringGenerations(*table->TieringPolicy, *policy);
    }
    if (table->CompactionPolicy && *(table->CompactionPolicy) == *policy)
        return false;
    PreserveTable(tid);
    table->CompactionPolicy = policy;
    return true;
}

void TSchemeModifier::PreserveTable(ui32 tid)
{
    if (RollbackState && !RollbackState->Tables.contains(tid)) {
        auto it = Scheme.Tables.find(tid);
        if (it != Scheme.Tables.end()) {
            RollbackState->Tables[tid] = it->second;
        } else {
            RollbackState->Tables[tid] = std::nullopt;
        }
    }
}

void TSchemeModifier::PreserveExecutor()
{
    if (RollbackState && !RollbackState->Executor) {
        RollbackState->Executor = Scheme.Executor;
    }
}

void TSchemeModifier::PreserveRedo()
{
    if (RollbackState && !RollbackState->Redo) {
        RollbackState->Redo = Scheme.Redo;
    }
}

}
}
