#pragma once

#include <ydb/core/tablet_flat/base/bloom_filter_defaults.h>
#include "flat_table_column.h"
#include "flat_page_iface.h"
#include "flat_tier_policy.h"
#include "util_basics.h"

#include <ydb/core/base/localdb.h>
#include <ydb/core/protos/scheme_log.pb.h>

#include <util/generic/map.h>
#include <util/generic/hash_set.h>
#include <util/generic/list.h>

namespace NKikimr {
namespace NTable {

using namespace NTabletFlatScheme;

using NKikimrCompaction::ECompactionStrategy;

using TCompactionPolicy = NLocalDb::TCompactionPolicy;

class TScheme {
public:
    using ECache = NPage::ECache;

    enum EDefault {
        DefaultRoom = 0,
        DefaultChannel = 1,
    };

    struct TRoom /* Storage unit settings (page collection) */ {
        TRoom() = default;

        TRoom(ui32 channel)
            : Main(channel)
        {

        }

        ui8 Main = DefaultChannel;      /* Primary channel for page collection  */
        TVector<ui8> Blobs = {DefaultChannel};     /* Channels for external blobs   */
        ui8 Outer = DefaultChannel;     /* Channel for outer values pack*/
    };

    /* Configuration of a group of columns, or placement of a tier when the
        tiering policy refers to the family (such a family has no columns)
     */
    struct TFamily {
        using ECodec = NPage::ECodec;
        using ECacheMode = NPage::ECacheMode;

        explicit TFamily(bool isNamedTier = false)
            : IsNamedTier(isNamedTier)
            , KeyIndexInDescriptor(isNamedTier)
            , GroupIndexesInDescriptor(isNamedTier)
        {
        }

        ui32 Room = DefaultRoom;
        ECache Cache = ECache::None;    /* How to cache data pages      */
        ECodec Codec = ECodec::Plain;   /* How to encode data pages     */
        ui32 CodecLevel = 1;           /* ZSTD compression level       */
        ui32 Small = Max<ui32>();       /* When pack values to outer blobs  */
        ui32 Large = Max<ui32>();       /* When keep values in single blobs */
        ECacheMode CacheMode = ECacheMode::Regular;

        bool IsNamedTier;

        /* Index placement when the family is used as a tier (see TPartLayout) */
        bool KeyIndexInDescriptor;      /* Main group index is in the descriptor page collection */
        bool GroupIndexesInDescriptor;  /* Other groups indexes are in the descriptor page collection */
    };

    using TColumn = NTable::TColumn;

    struct TTableSchema {
        using TColumns = THashMap<ui32, TColumn>;
        using TColumnNames = THashMap<TString, ui32>;

        TColumns Columns;
        TColumnNames ColumnNames;
        TVector<ui32> KeyColumns; // key columns sorted by order
    };

    struct TTableInfo : public TTableSchema {
        TTableInfo(TString name, ui32 id)
            : Id(id)
            , Name(std::move(name))
            , CompactionPolicy(NLocalDb::CreateDefaultTablePolicy())
        {
            Families[TColumn::LeaderFamily];
            Rooms[DefaultRoom];
        }

        ui32 Id;
        TString Name;
        THashMap<ui32, TRoom> Rooms;
        THashMap<ui32, TFamily> Families;

        TIntrusiveConstPtr<TCompactionPolicy> CompactionPolicy;
        bool ColdBorrow = false;
        struct TByKeyFilterPrefix {
            ui32 PrefixLength = 0;
            double FalsePositiveProbability = DefaultBloomFilterFpp;

            bool operator==(const TByKeyFilterPrefix&) const = default;
            auto operator<=>(const TByKeyFilterPrefix&) const = default;
        };
        TVector<TByKeyFilterPrefix> ByKeyFilterPrefixes;
        bool EraseCacheEnabled = false;
        ui32 EraseCacheMinRows = 0; // 0 means use default
        ui32 EraseCacheMaxBytes = 0; // 0 means use default
        ui32 SpecialTableType = 0; // maps to NKikimrSchemeOp::ESpecialTableType

        std::optional<TTieringPolicy> TieringPolicy; // refers to families as tiers
        bool UsesTiering() const;

        // When true this table has an in-memory caching enabled that has not been processed yet
        mutable bool PendingCacheEnable = false; // has unprocessed NPage::ECache change
        mutable bool PendingCacheModeChange = false; // has unprocessed NPage::ECacheMode change
    };

    struct TRedo {
        /* Do not put cell values below this byte limit to external blobs
            on writing redo log update entries (annex to log). By default
            this limit is taken from Large field of family settings. Thus

                effective = Max(Annex, TFamily::Large)

            However cell value may be converted to external blob eventually
            on compaction if Annex field overrides actual Large setting for
            cell. This feature is required for testing and for ability to
            turn off annex at all putting Max<ui32>() to Annex setting.
         */

        ui32 Annex = 512;   /* some reasonably low default value */
    };

    struct TExecutorInfo {
        ui64 CacheSize = 384 * 1024; // (DEPRECATED)
        bool AllowLogBatching = false;
        bool LogFastTactic = true;
        TDuration LogFlushPeriod = TDuration::MicroSeconds(500);
        ui32 LimitInFlyTx = 0;
        TString ResourceProfile = "default";
        ECompactionStrategy DefaultCompactionStrategy = NKikimrCompaction::CompactionStrategyGenerational;
    };

    const TTableInfo* GetTableInfo(ui32 id) const { return const_cast<TScheme*>(this)->GetTableInfo(id); }
    const TColumn* GetColumnInfo(ui32 table, ui32 id) const { return const_cast<TScheme*>(this)->GetColumnInfo(const_cast<TScheme*>(this)->GetTableInfo(table), id); }

    TAutoPtr<TSchemeChanges> GetSnapshot() const;

    inline TTableInfo* GetTableInfo(ui32 id) {
        return Tables.FindPtr(id);
    }

    inline TColumn* GetColumnInfo(TTableInfo* ptable, ui32 id) {
        return ptable ? ptable->Columns.FindPtr(id) : nullptr;
    }

    inline const TColumn* GetColumnInfo(const TTableInfo* ptable, ui32 id) const {
        return ptable ? ptable->Columns.FindPtr(id) : nullptr;
    }

    bool IsEmpty() const {
        return Tables.empty();
    }

    const TRoom* DefaultRoomFor(ui32 id) const
    {
        if (auto *table = GetTableInfo(id))
            return table->Rooms.FindPtr(DefaultRoom);

        return nullptr;
    }

    const TFamily* DefaultFamilyFor(ui32 id) const
    {
        if (auto *table = GetTableInfo(id))
            return table->Families.FindPtr(TColumn::LeaderFamily);

        return nullptr;
    }

    ECompactionStrategy CompactionStrategyFor(ui32 id) const
    {
        if (auto *table = GetTableInfo(id)) {
            auto strategy = table->CompactionPolicy->CompactionStrategy;
            if (strategy != NKikimrCompaction::CompactionStrategyUnset) {
                if (strategy == NKikimrCompaction::CompactionStrategySharded) {
                    // Sharded strategy doesn't exist anymore
                    // Use the safe generational strategy instead
                    strategy = NKikimrCompaction::CompactionStrategyGenerational;
                }
                return strategy;
            }
        }

        return Executor.DefaultCompactionStrategy;
    }

    THashMap<ui32, TTableInfo> Tables;
    THashMap<TString, ui32> TableNames;
    TExecutorInfo Executor;
    TRedo Redo;
};

/**
 * This structure holds the rollback state for database schema, which allows
 * schema to be rolled back to initial state when transaction decides not to
 * commit. As this almost never happens it doesn't need to be very efficient.
 */
struct TSchemeRollbackState {
    // This hash map has key for each modified table, where value either holds
    // previous table schema, or empty if table didn't exist.
    THashMap<ui32, std::optional<TScheme::TTableInfo>> Tables;
    // Previous executor settings if modified
    std::optional<TScheme::TExecutorInfo> Executor;
    // Previous redo settings if modified
    std::optional<TScheme::TRedo> Redo;
};

/**
 * Sink is used to inspect and apply alter records
 */
class IAlterSink {
public:
    /**
     * Sink attempts to apply the given alter record. When the return value
     * is true the record is deemed useful, otherwise it is discarded.
     */
    virtual bool ApplyAlterRecord(const TAlterRecord& record) = 0;
};

// scheme delta
class TAlter {
public:
    using ECodec = NPage::ECodec;
    using ECache = NPage::ECache;
    using ECacheMode = NPage::ECacheMode;

    TAlter(IAlterSink* sink = nullptr)
        : Sink(sink)
    { }

    explicit operator bool() const noexcept;

    const TSchemeChanges& operator*() const noexcept
    {
        return Log;
    }

    TAlter& Merge(const TSchemeChanges &delta);
    TAlter& AddTable(const TString& name, ui32 id);
    TAlter& DropTable(ui32 id);
    TAlter& AddColumn(ui32 table, const TString& name, ui32 id, ui32 type, bool notNull, bool isSensitive, TCell null = { }, bool setNotNullInProgress = false);
    TAlter& AddColumnWithTypeInfo(ui32 table, const TString& name, ui32 id, ui32 type,
            const std::optional<NKikimrProto::TTypeInfo>& typeInfoProto, bool notNull, bool isSensitive, TCell null = { }, bool setNotNullInProgress = false);
    TAlter& DropColumn(ui32 table, ui32 id);
    TAlter& AddColumnToFamily(ui32 table, ui32 column, ui32 family);
    TAlter& AddFamily(ui32 table, ui32 family, ui32 room, bool isNamedTier = false);
    TAlter& AddColumnToKey(ui32 table, ui32 column);
    TAlter& SetFamilyCompression(ui32 table, ui32 family, ECodec codec, ui32 codecLevel = 1);
    TAlter& SetFamilyCacheMode(ui32 table, ui32 family, ECacheMode cacheMode);
    TAlter& SetFamilyCache(ui32 table, ui32 family, ECache cache);
    TAlter& SetFamily(ui32 table, ui32 family, ECache cache, ECodec codec); // legacy
    TAlter& SetFamilyBlobs(ui32 table, ui32 family, ui32 small, ui32 large);
    TAlter& SetFamilyIndexPlacement(ui32 table, ui32 family, bool keyIndexInDescriptor, bool groupIndexesInDescriptor);
    // The family must be unused by columns, compaction generations and tiering rules.
    TAlter& DropFamily(ui32 table, ui32 family);
    TAlter& SetRoom(ui32 table, ui32 room, ui32 main, const TSet<ui32>& blobs, ui32 outer);
    TAlter& SetRedo(ui32 annex);
    TAlter& SetExecutorCacheSize(ui64 cacheSize);
    TAlter& SetExecutorFastLogPolicy(bool allow);
    TAlter& SetExecutorAllowLogBatching(bool allow);
    TAlter& SetExecutorLogFlushPeriod(TDuration flushPeriod);
    TAlter& SetExecutorLimitInFlyTx(ui32 limitTxInFly);
    TAlter& SetExecutorResourceProfile(const TString &name);
    // Referenced tier families must already exist; keep generations for all active tiering rules.
    TAlter& SetCompactionPolicy(ui32 tableId, const TCompactionPolicy& newPolicy);
    TAlter& SetByKeyFilter(ui32 tableId, bool enabled);
    TAlter& SetByKeyFilterPrefixes(ui32 tableId, const TVector<TScheme::TTableInfo::TByKeyFilterPrefix>& prefixes);
    TAlter& SetColdBorrow(ui32 tableId, bool enabled);
    TAlter& SetEraseCache(ui32 tableId, bool enabled, ui32 minRows, ui32 maxBytes);
    TAlter& SetSpecialTableType(ui32 tableId, ui32 type);
    // Create the target families and their compaction generations before setting the rules.
    TAlter& SetTieringPolicy(ui32 tableId, const TTieringPolicy& policy);
    TAlter& ResetTieringPolicy(ui32 tableId);
    TAlter& SetRewrite();

    TAutoPtr<TSchemeChanges> Flush();

private:
    TAlter& ApplyLastRecord();

protected:
    IAlterSink* Sink;
    TSchemeChanges Log;
};

}}
