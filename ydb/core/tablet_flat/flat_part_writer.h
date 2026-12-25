#pragma once

#include "flat_abi_evol.h"
#include "flat_page_codec.h"
#include "flat_page_btree_index_writer.h"
#include "flat_page_conf.h"
#include "flat_page_gstat.h"
#include "flat_page_txidstat.h"
#include "flat_page_writer.h"
#include "flat_page_other.h"
#include "flat_part_iface.h"
#include "flat_part_overlay.h"
#include "flat_part_slice.h"
#include "flat_part_laid.h"
#include "flat_row_state.h"
#include "flat_bloom_writer.h"
#include "util_fmt_abort.h"

#include <ydb/core/tablet_flat/protos/flat_table_part.pb.h>
#include <ydb/core/util/intrusive_heap.h>
#include <util/system/sanitizers.h>

namespace NKikimr {
namespace NTable {

    class TPartWriter final : public TAtomicRefCount<TPartWriter>, protected ISaver {
        using ECodec = NPage::ECodec;

        enum : size_t {
            GarbageStatsMaxSize = 100,
            GarbageStatsMaxBuildSize = 10000,
        };

    public:
        TPartWriter() = delete;
        TPartWriter(const TPartWriter&) = delete;

        TPartWriter(TIntrusiveConstPtr<TPartScheme> scheme, TTagsRef tags, IPageWriter& pager,
                        const NPage::TConf &conf, TEpoch epoch)
            : Final(conf.Final)
            , CutIndexKeys(conf.CutIndexKeys)
            , WriteBTreeIndexV1(conf.WriteBTreeIndexV1)
            , WriteBTreeIndexV2(conf.WriteBTreeIndexV2)
            , WriteBTreeIndex(WriteBTreeIndexV1 || WriteBTreeIndexV2)
            , WriteFlatIndex(conf.WriteFlatIndex || !WriteBTreeIndex)
            , Epoch(epoch)
            , SliceSize(conf.SliceSize)
            , MainPageCollectionEdge(conf.MainPageCollectionEdge)
            , SmallPageCollectionEdge(conf.SmallPageCollectionEdge)
            , UnderlayMask(conf.UnderlayMask)
            , SplitKeys(conf.SplitKeys)
            , MinRowVersion(conf.MinRowVersion)
            , Slots(conf.Groups.size(), conf.Layout)
            , Scheme(scheme)
            , Pager(pager)
            , FrameL(tags.size())
            , FrameS(tags.size())
            , EraseRowState(tags.size())
            , SchemeData(scheme->Serialize())
        {
            Y_ENSURE(!(conf.WriteFlatIndex && conf.WriteBTreeIndexV2),
                     "V2 b-tree index replaces the flat index, can't write both");
            for (ui32 group : xrange(conf.Groups.size())) {
                Groups.emplace_back(scheme, conf, tags, NPage::TGroupId(group), Slots);
                Histories.emplace_back(scheme, conf, tags, NPage::TGroupId(group, true), Slots);
            }

            for (const auto& bloomPrefix : conf.ByKeyFilterPrefixes) {
                ui32 prefixLen = bloomPrefix.PrefixLength;
                double fpp = bloomPrefix.FalsePositiveProbability;
                Y_ENSURE(prefixLen > 0 && prefixLen <= Scheme->Groups[0].ColsKeyData.size(),
                    "Bloom filter prefix " << prefixLen << " exceeds key column count " << Scheme->Groups[0].ColsKeyData.size());
                if (MainPageCollectionEdge || SmallPageCollectionEdge || !conf.MaxRows) {
                    ByKeyPrefixes.emplace_back(prefixLen, MakeHolder<NBloom::TQueue>(fpp));
                } else {
                    ByKeyPrefixes.emplace_back(prefixLen, MakeHolder<NBloom::TWriter>(conf.MaxRows, fpp));
                }
            }

            if (!Final && UnderlayMask) {
                UnderlayMask->Reset();
            }

            if (SplitKeys) {
                SplitKeys->Reset();
            }

            // This is used to write delayed erase markers
            EraseRowState.Touch(ERowOp::Erase);
        }

        void BeginKey(TCellsRef key) {
            Y_ENSURE(Phase == 0, "BeginKey called after Finish");

            RelocatedGlobs.clear();
            KeyState.Key = key;
            KeyState.LastVersion = TRowVersion::Max();
            KeyState.LastWritten = TRowVersion::Max();
            KeyState.RowId = Max<TRowId>();
            KeyState.WrittenDeltas = 0;
            KeyState.Written = 0;
            KeyState.Final = Final || (UnderlayMask && !UnderlayMask->HasKey(key));
            KeyState.DelayedErase = false;
            KeyState.LockMode = ELockMode::None;

            if (SplitKeys && SplitKeys->ShouldSplit(key) && NextSliceFirstRowId != Max<TRowId>()) {
                // Force a new slice on flush
                NextSliceForce = true;

                // Perform a forced flush of all data pages
                for (auto& g : Groups) {
                    g.Data.Flush(*this);
                }

                Y_DEBUG_ABORT_UNLESS(!NextSliceForce);
                Y_DEBUG_ABORT_UNLESS(NextSliceFirstRowId == Max<TRowId>());
            }
        }

        void AddKeyLock(ELockMode lockMode, ui64 lockTxId)
        {
            Y_ENSURE(KeyState.LockMode == ELockMode::None, "Cannot add multiple locks");
            Y_ENSURE(KeyState.Written == 0, "Cannot add lock after committed versions");
            Y_ENSURE(lockMode != ELockMode::None, "Cannot add lock with mode == None");
            Y_ENSURE(lockTxId != 0, "Cannot add lock with txId == 0");

            KeyState.LockMode = lockMode;
            KeyState.LockTxId = lockTxId;
        }

        void AddKeyDelta(const TRowState& row, ui64 txId, ui32 savepointSeqNum = 0)
        {
            Y_ENSURE(KeyState.Written == 0, "Cannot add deltas after committed versions");
            Y_ENSURE(txId != 0, "Cannot add delta with txId == 0");

            WriteDeltaRow(row, txId, savepointSeqNum);
        }

        void AddKeyVersion(const TRowState& row, TRowVersion version)
        {
            Y_DEBUG_ABORT_UNLESS(version < KeyState.LastVersion, "Key versions must be in descending order");

            if (row != ERowOp::Erase) {
                WriteRow(row, version, KeyState.DelayedErase ? KeyState.LastVersion : TRowVersion::Max());
                KeyState.LastWritten = version;
            } else if (!KeyState.Written && KeyState.DelayedErase) {
                // Consecutive erases have the same row image, but their newest
                // version is still needed for snapshot write conflict checks.
                // Keep it before the older erase replaces LastVersion, which
                // bounds the visibility of any following historical data.
                WriteRow(EraseRowState, KeyState.LastVersion, TRowVersion::Max());
                KeyState.LastWritten = KeyState.LastVersion;
            }

            KeyState.LastVersion = version;
            KeyState.DelayedErase = row == ERowOp::Erase;
        }

        ui32 EndKey()
        {
            if (KeyState.DelayedErase && (!KeyState.Final ||
                (!KeyState.Written && KeyState.LastVersion > TRowVersion::Min())))
            {
                // Even a final key needs its newest erase as a conflict fence.
                // It can be dropped after version cleanup rewinds it to Min.
                WriteRow(EraseRowState, KeyState.LastVersion, TRowVersion::Max());
                KeyState.LastWritten = KeyState.LastVersion;
                KeyState.DelayedErase = false;
            } else if (!KeyState.Written) {
                if (KeyState.LockMode != ELockMode::None) {
                    WriteDeltaRow(TRowState(), KeyState.LockTxId);
                    Y_DEBUG_ABORT_UNLESS(KeyState.LockMode == ELockMode::None);
                }
                if (KeyState.WrittenDeltas) {
                    // We have written some deltas, but no committed versions
                    // We need to properly flush uncommitted deltas
                    FlushDeltaRows();
                }
            }

            return KeyState.Written + KeyState.WrittenDeltas;
        }

        ERowOp AddRowLegacy(TCellsRef key, const TRowState& row)
        {
            BeginKey(key);
            AddKeyVersion(row, TRowVersion::Min());
            EndKey();

            if (KeyState.Written == 0) {
                return ERowOp::Absent;
            }

            return row.GetRowState();
        }

        TWriteStats Finish()
        {
            Flush(true);

            return std::move(WriteStats);
        }

    private:
        void WriteRow(const TRowState& row, TRowVersion minVersion, TRowVersion maxVersion)
        {
            if (KeyState.Written == 0) {
                WriteMainRow(row, minVersion, maxVersion);
            } else {
                WriteHistoryRow(row, minVersion, maxVersion);
            }

            ++KeyState.Written;
        }

        void WriteDeltaRow(const TRowState& row, ui64 txId, ui32 savepointSeqNum = 0)
        {
            Y_ENSURE(Phase == 0, "WriteDeltaRow called after Finish");

            ui64 overheadBytes = 0;
            for (size_t groupIdx : xrange(Groups.size())) {
                auto& g = Groups[groupIdx];
                // N.B. non-main groups have no key
                TCellsRef groupKey = groupIdx == 0 ? KeyState.Key : TCellsRef{ };
                g.NextDataSize = g.Data.CalcSize(groupKey, row, *this, KeyState.Final, TRowVersion::Min(), TRowVersion::Max(), txId, KeyState.LockMode, KeyState.LockTxId, savepointSeqNum);
                g.NextIndexSize = WriteFlatIndex ? g.FlatIndex.CalcSize(groupKey) : 0;
                g.NextBTreeIndexSize = WriteBTreeIndex ? (WriteBTreeIndexV2 ? g.BTreeIndexV2.CalcSize(groupKey) : g.BTreeIndexV1.CalcSize(groupKey)) : 0;
                overheadBytes += (
                    g.NextDataSize.DataPageSize +
                    g.NextDataSize.SmallSize +
                    g.NextDataSize.LargeSize);
            }

            if (KeyState.WrittenDeltas == 0 && NeedFlush()) {
                Flush(false);

                // Next part would not have overflow
                for (auto& g : Groups) {
                    g.NextDataSize.Overflow = false;
                }
            }

            if (KeyState.LockMode != ELockMode::None && KeyState.LockTxId != txId) {
                Current.TxIdStatsBuilder.AddRow(KeyState.LockTxId, sizeof(NPage::TDataPage::TLocked));
                overheadBytes -= sizeof(NPage::TDataPage::TLocked);
            }
            Current.TxIdStatsBuilder.AddRow(txId, overheadBytes);
            Current.DeltaRows += 1;

            // Uncommitted rows may we be committed using any version in the future
            Y_DEBUG_ABORT_UNLESS(MinRowVersion == TRowVersion::Min());
            Current.MinRowVersion = TRowVersion::Min();
            Current.MaxRowVersion = TRowVersion::Max();
            Current.Versioned = true;

            // Flush previous (possibly duplicate) row
            FrameS.FlushRow();
            FrameL.FlushRow();

            if (KeyState.LockMode != ELockMode::None) {
                Current.RowLocks = true;
            }

            if (savepointSeqNum) {
                Current.SavepointSeqNums = true;
            }

            for (size_t groupIdx : xrange(Groups.size())) {
                auto& g = Groups[groupIdx];
                // N.B. non-main groups have no key
                TCellsRef groupKey = groupIdx == 0 ? KeyState.Key : TCellsRef{ };
                g.Data.Add(g.NextDataSize, groupKey, row, *this, KeyState.Final, TRowVersion::Min(), TRowVersion::Max(), txId, KeyState.LockMode, KeyState.LockTxId, savepointSeqNum);
            }

            KeyState.LockMode = ELockMode::None;
            ++KeyState.WrittenDeltas;
        }

        void FlushDeltaRows()
        {
            Y_ENSURE(Phase == 0, "FlushDeltaRows called after Finish");

            for (size_t groupIdx : xrange(Groups.size())) {
                auto& g = Groups[groupIdx];
                g.Data.FlushDeltas();
            }

            Current.Rows += 1;

            FinishMainKey(false);
        }

        void WriteMainRow(const TRowState& row, TRowVersion minVersion, TRowVersion maxVersion)
        {
            Y_ENSURE(Phase == 0, "WriteMainRow called after Finish");

            Y_DEBUG_ABORT_UNLESS(minVersion < maxVersion);

            const bool retainedErase = KeyState.Final && row == ERowOp::Erase && minVersion > TRowVersion::Min();
            const TRowVersion garbageVersion = row == ERowOp::Erase && minVersion > TRowVersion::Min()
                ? minVersion : maxVersion;

            ui64 overheadBytes = 0;
            for (size_t groupIdx : xrange(Groups.size())) {
                auto& g = Groups[groupIdx];
                // N.B. non-main groups have no key
                TCellsRef groupKey = groupIdx == 0 ? KeyState.Key : TCellsRef{ };
                g.NextDataSize = g.Data.CalcSize(groupKey, row, *this, KeyState.Final, minVersion, maxVersion, /* txId */ 0, KeyState.LockMode, KeyState.LockTxId);
                g.NextIndexSize = WriteFlatIndex ? g.FlatIndex.CalcSize(groupKey) : 0;
                g.NextBTreeIndexSize = WriteBTreeIndex ? (WriteBTreeIndexV2 ? g.BTreeIndexV2.CalcSize(groupKey) : g.BTreeIndexV1.CalcSize(groupKey)) : 0;

                // FIXME: not each row produces index row so overhead bytes shouldn't add index size
                overheadBytes += (
                        g.NextDataSize.DataPageSize +
                        g.NextDataSize.SmallSize +
                        g.NextDataSize.LargeSize +
                        g.NextIndexSize +
                        g.NextBTreeIndexSize);
            }

            if (KeyState.WrittenDeltas == 0 && NeedFlush()) {
                Flush(false);

                // Next part would not have overflow
                for (auto& g : Groups) {
                    g.NextDataSize.Overflow = false;
                }
            }

            if (KeyState.LockMode != ELockMode::None) {
                Current.TxIdStatsBuilder.AddRow(KeyState.LockTxId, sizeof(NPage::TDataPage::TLocked));
                overheadBytes -= sizeof(NPage::TDataPage::TLocked);
            }

            Current.Rows += 1;
            bool erased = (row == ERowOp::Erase || maxVersion < TRowVersion::Max());
            Current.Drops += erased ? 1 : 0;
            Current.HiddenRows += (maxVersion < TRowVersion::Max() ? 1 : 0);
            Current.RetainedErases += retainedErase ? 1 : 0;

            if (!Current.Versioned && (minVersion > TRowVersion::Min() || maxVersion < TRowVersion::Max())) {
                Current.Versioned = true;
            }

            Current.MinRowVersion = Min(Current.MinRowVersion, minVersion);
            Current.MaxRowVersion = Max(Current.MaxRowVersion, minVersion);
            if (maxVersion < TRowVersion::Max()) {
                Current.MaxRowVersion = Max(Current.MaxRowVersion, maxVersion);
            }

            Y_DEBUG_ABORT_UNLESS(minVersion >= MinRowVersion);
            if (minVersion == MinRowVersion) {
                // Don't waste bytes writing a statically known minimum version
                minVersion = TRowVersion::Min();
            }

            // Flush previous (possibly duplicate) row
            FrameS.FlushRow();
            FrameL.FlushRow();

            if (KeyState.LockMode != ELockMode::None) {
                // This lock may end up as a lock-only delta in the future, make sure we account for version uncertainty
                Y_DEBUG_ABORT_UNLESS(MinRowVersion == TRowVersion::Min());
                Current.MinRowVersion = TRowVersion::Min();
                Current.MaxRowVersion = TRowVersion::Max();
                Current.Versioned = true;
                Current.RowLocks = true;
            }

            for (size_t groupIdx : xrange(Groups.size())) {
                auto& g = Groups[groupIdx];
                // N.B. non-main groups have no key
                TCellsRef groupKey = groupIdx == 0 ? KeyState.Key : TCellsRef{ };
                g.Data.Add(g.NextDataSize, groupKey, row, *this, KeyState.Final, minVersion, maxVersion, /* txId */ 0, KeyState.LockMode, KeyState.LockTxId);
            }
            KeyState.LockMode = ELockMode::None;

            FinishMainKey(erased);

            if (garbageVersion < TRowVersion::Max()) {
                // A removed prefix ending at this version makes a hidden row
                // unreachable, or rewinds a head erase to Min for final elision.
                Current.GarbageStatsBuilder.Add(garbageVersion, overheadBytes);
                if (Current.GarbageStatsBuilder.Size() > GarbageStatsMaxBuildSize) {
                    Current.GarbageStatsBuilder.ShrinkTo(GarbageStatsMaxSize);
                }
            }
        }

        void FinishMainKey(bool erased)
        {
            KeyState.RowId = Groups[0].Data.GetLastRowId();

            if (!ByKeyPrefixes.empty()) {
                const NBloom::TPrefix prefix(KeyState.Key);
                for (auto& [prefixLen, writer] : ByKeyPrefixes) {
                    writer->Add(NBloom::THash::Root(prefix.Get(prefixLen)));
                }
            }

            for (auto& g : Groups) {
                g.LastKeyIndexSize = g.NextIndexSize;
                if (!g.FirstKeyIndexSize) {
                    g.FirstKeyIndexSize = g.NextIndexSize;
                    g.FirstKeyBTreeIndexSize = g.NextBTreeIndexSize;
                }
            }

            if (NextSliceFirstRowId == Max<TRowId>()) {
                NextSliceFirstRowId = Groups[0].Data.GetLastRowId();
                NextSliceFirstKey = TSerializedCellVec(KeyState.Key);
            }

            if (erased) {
                Current.BTreeIndexErasedRowCount++;
            }
        }

        void WriteHistoryRow(const TRowState& row, TRowVersion minVersion, TRowVersion maxVersion)
        {
            Y_ENSURE(Phase == 0, "WriteHistoryRow called after Finish");

            Y_DEBUG_ABORT_UNLESS(minVersion < maxVersion);

            // Mark main group row as having a history
            Groups[0].Data.GetLastRecord().MarkHasHistory();

            // We store minVersion as part of the key
            TCell syntheticKeyCells[3] = {
                TCell::Make(KeyState.RowId),
                TCell::Make(minVersion.Step),
                TCell::Make(minVersion.TxId),
            };
            TCellsRef syntheticKey{ syntheticKeyCells, 3 };

            ui64 overheadBytes = 0;
            for (size_t groupIdx : xrange(Histories.size())) {
                auto& g = Histories[groupIdx];
                // N.B. non-main groups have no key
                TCellsRef groupKey = groupIdx == 0 ? syntheticKey : TCellsRef{ };
                g.NextDataSize = g.Data.CalcSize(groupKey, row, *this, KeyState.Final, TRowVersion::Min(), maxVersion, /* txId */ 0);
                g.NextIndexSize = WriteFlatIndex ? g.FlatIndex.CalcSize(groupKey) : 0;
                g.NextBTreeIndexSize = WriteBTreeIndex ? (WriteBTreeIndexV2 ? g.BTreeIndexV2.CalcSize(groupKey) : g.BTreeIndexV1.CalcSize(groupKey)) : 0;

                // FIXME: not each row produces index row so overhead bytes shouldn't add index size
                overheadBytes += (
                        g.NextDataSize.DataPageSize +
                        g.NextDataSize.SmallSize +
                        g.NextDataSize.LargeSize +
                        g.NextIndexSize + 
                        g.NextBTreeIndexSize);
            }

            // When max version is not max there are 2 rows (one is a virtual drop)
            Current.HiddenRows += (maxVersion < TRowVersion::Max() ? 2 : 1);
            Current.HiddenDrops += (row == ERowOp::Erase || maxVersion < TRowVersion::Max() ? 1 : 0);

            Current.HistoryWritten += 1;
            Current.Versioned = true;

            Current.MinRowVersion = Min(Current.MinRowVersion, minVersion);
            Current.MaxRowVersion = Max(Current.MaxRowVersion, minVersion);
            if (maxVersion < TRowVersion::Max()) {
                Current.MaxRowVersion = Max(Current.MaxRowVersion, maxVersion);
            }

            // Flush previous (possibly duplicate) row
            FrameS.FlushRow();
            FrameL.FlushRow();

            for (size_t groupIdx : xrange(Histories.size())) {
                auto& g = Histories[groupIdx];
                // Use the main row id for saved blobs
                g.Data.SetBlobRowId(KeyState.RowId);
                // N.B. non-main groups have no key
                TCellsRef groupKey = groupIdx == 0 ? syntheticKey : TCellsRef{ };
                g.Data.Add(g.NextDataSize, groupKey, row, *this, KeyState.Final, TRowVersion::Min(), maxVersion, /* txId */ 0);
            }

            for (auto& g : Histories) {
                g.LastKeyIndexSize = g.NextIndexSize;
                if (!g.FirstKeyIndexSize) {
                    g.FirstKeyIndexSize = g.NextIndexSize;
                    g.FirstKeyBTreeIndexSize = g.NextBTreeIndexSize;
                }
            }

            // A history row stops being visible at its erase or at the next stored version.
            Current.GarbageStatsBuilder.Add(Min(maxVersion, KeyState.LastWritten), overheadBytes);
            if (Current.GarbageStatsBuilder.Size() > GarbageStatsMaxBuildSize) {
                Current.GarbageStatsBuilder.ShrinkTo(GarbageStatsMaxSize);
            }
        }

        bool NeedFlush() const
        {
            // Check if adding this row would overflow page collection size limits
            if (Current.Rows > 0) {
                if (SmallPageCollectionEdge != Max<ui64>()) {
                    ui64 smallPageCollectionSize = Current.SmallWritten;
                    for (auto& g : Groups) {
                        smallPageCollectionSize += g.NextDataSize.SmallSize;
                        smallPageCollectionSize += g.NextDataSize.NewSmallRefs * sizeof(NPage::TLabel);
                    }

                    if (smallPageCollectionSize > SmallPageCollectionEdge) {
                        return true;
                    }
                }

                if (MainPageCollectionEdge != Max<ui64>()) {
                    ui64 indexSize = 0;
                    ui32 smallRefs = 0;
                    ui32 largeRefs = 0;
                    for (auto& g : Groups) {
                        if (WriteFlatIndex) {
                            indexSize += g.FlatIndex.BytesUsed() + g.FirstKeyIndexSize;
                        }
                        if (WriteBTreeIndex) {
                            indexSize += (WriteBTreeIndexV2 ? g.BTreeIndexV2.EstimateBytesUsed() : g.BTreeIndexV1.EstimateBytesUsed()) + g.FirstKeyBTreeIndexSize;
                        }
                        if (g.NextDataSize.Overflow) {
                            // On overflow we would have to start a new data page
                            // This would require a new entry in the index
                            indexSize += g.NextIndexSize;
                            indexSize += g.NextBTreeIndexSize;
                        }
                        smallRefs += g.NextDataSize.NewSmallRefs + g.NextDataSize.ReusedSmallRefs;
                        largeRefs += g.NextDataSize.NewLargeRefs + g.NextDataSize.ReusedLargeRefs;
                    }

                    // Main index always includes an entry for the last key
                    indexSize += Groups[0].NextIndexSize;

                    ui64 byKeyPrefixesSize = 0;
                    for (auto& [_, writer] : ByKeyPrefixes) {
                        byKeyPrefixesSize += writer->EstimateBytesUsed(1);
                    }

                    ui64 mainPageCollectionSize = Current.MainWritten
                            + Groups[0].Data.BytesUsed()
                            + Groups[0].NextDataSize.DataPageSize
                            + indexSize
                            + FrameS.EstimateBytesUsed(smallRefs)
                            + FrameL.EstimateBytesUsed(largeRefs)
                            + Globs.EstimateBytesUsed(largeRefs)
                            + byKeyPrefixesSize
                            + SchemeData.size();

                    // On overflow we would have to start a new data page
                    if (Groups[0].NextDataSize.Overflow) {
                        mainPageCollectionSize += Groups[0].Data.PrefixSize();
                    }

                    if (mainPageCollectionSize > MainPageCollectionEdge) {
                        return true;
                    }
                }
            }

            return false;
        }

        void Flush(bool last)
        {
            // The first group must write the last key
            Y_ENSURE(std::exchange(Phase, 1) == 0, "Called twice");

            for (size_t i : xrange<size_t>(1, Groups.size())) {
                Groups[i].Data.Flush(*this);
            }
            for (auto& g : Histories) {
                g.Data.Flush(*this);
            }
            // Main index should have correct groups data size
            Groups[0].Data.Flush(*this);

            if (Current.Rows > 0) {
                Y_ENSURE(Phase == 2, "Missed the last Save call");

                WriteStats.Rows += Current.Rows;
                WriteStats.Drops += Current.Drops;
                WriteStats.Bytes += Current.Bytes;
                WriteStats.Coded += Current.Coded;
                WriteStats.HiddenRows += Current.HiddenRows;
                WriteStats.HiddenDrops += Current.HiddenDrops;
                WriteStats.RetainedErases += Current.RetainedErases;

                Current.BTreeGroupIndexes.clear();
                Current.BTreeHistoricIndexes.clear();
                if (WriteBTreeIndex) {
                    /* When dual-write is active, also finish the V1 shadow */
                    auto finishBTree = [&](TGroupState& g) -> NPage::TBtreeIndexMeta {
                        auto meta = WriteBTreeIndexV2 ? g.BTreeIndexV2.Finish(Pager, g.IndexSlot) : g.BTreeIndexV1.Finish(Pager, g.IndexSlot);
                        if (WriteBTreeIndexV2 && g.WriteBTreeIndexV1) {
                            auto v1ShadowMeta = g.BTreeIndexV1.Finish(Pager, g.IndexSlot);
                            meta.RootV1 = v1ShadowMeta.RootV1PageId();
                            meta.LevelCountV1 = v1ShadowMeta.LevelCountV1;
                            meta.IndexSize += v1ShadowMeta.IndexSize;
                        }
                        return meta;
                    };
                    Current.BTreeGroupIndexes.reserve(Groups.size());
                    for (auto& g : Groups) {
                        Current.BTreeGroupIndexes.push_back(finishBTree(g));
                    }
                    if (Current.HistoryWritten > 0) {
                        Current.BTreeHistoricIndexes.reserve(Histories.size());
                        for (auto& g : Histories) {
                            Current.BTreeHistoricIndexes.push_back(finishBTree(g));
                        }
                    }
                }

                Current.FlatHistoricIndexes.clear();
                Current.FlatGroupIndexes.clear();
                Current.FlatIndex = Max<TPageId>();
                if (WriteFlatIndex) {
                    if (Current.HistoryWritten > 0) {
                        Current.FlatHistoricIndexes.reserve(Histories.size());
                        for (auto& g : Histories) {
                            Current.FlatHistoricIndexes.push_back(WriteGetId(g.FlatIndex.Flush(), EPage::FlatIndex, g.IndexSlot));
                        }
                    }

                    if (Groups.size() > 1) {
                        Current.FlatGroupIndexes.reserve(Groups.size() - 1);
                        for (ui32 group : xrange(ui32(1), ui32(Groups.size()))) {
                            Current.FlatGroupIndexes.push_back(WriteGetId(Groups[group].FlatIndex.Flush(), EPage::FlatIndex, Groups[group].IndexSlot));
                        }
                    }

                    Current.FlatIndex = WriteGetId(Groups[0].FlatIndex.Flush(), EPage::FlatIndex, Groups[0].IndexSlot);
                }

                const ui32 descriptorSlot = Slots.DescriptorSlot();
                Current.Large = WriteIfGetId(FrameL.Make(), EPage::Frames, descriptorSlot);
                Current.Small = WriteIfGetId(FrameS.Make(), EPage::Frames, descriptorSlot);
                Current.Globs = WriteIfGetId(Globs.Make(), EPage::Globs, descriptorSlot);
                Current.ByKeyPrefixPages.clear();
                for (auto& [prefixLen, writer] : ByKeyPrefixes) {
                    if (TPageId pageId = WriteIfGetId(writer->Make(), EPage::Bloom, descriptorSlot); pageId != Max<TPageId>()) {
                        Current.ByKeyPrefixPages.emplace_back(prefixLen, pageId);
                    }
                }

                if (Current.GarbageStatsBuilder) {
                    Current.GarbageStatsBuilder.ShrinkTo(GarbageStatsMaxSize);
                    Current.GarbageStats = WriteIfGetId(Current.GarbageStatsBuilder.Finish(), EPage::GarbageStats, descriptorSlot);
                }

                if (Current.TxIdStatsBuilder) {
                    Current.TxIdStats = WriteIfGetId(Current.TxIdStatsBuilder.Finish(), EPage::TxIdStats, descriptorSlot);
                }

                Current.Scheme = WriteGetId(SchemeData, EPage::Schem2, descriptorSlot);
                WriteInplace(Current.Scheme, MakeMetaBlob(last));

                Y_ENSURE(Slices && *Slices, "Flushing bundle without a run");

                Pager.Finish(TOverlay{ nullptr, std::move(Slices) }.Encode());
                ++WriteStats.Parts;
            }

            if (!last) {
                for (auto& g : Groups) {
                    g.Data.Reset();
                    g.FlatIndex.Reset();
                    if (WriteBTreeIndexV2) {
                        g.BTreeIndexV2.Reset();
                    }
                    if (g.WriteBTreeIndexV1) {
                        g.BTreeIndexV1.Reset();
                    }
                }
                for (auto& g : Histories) {
                    g.Data.Reset();
                    g.FlatIndex.Reset();
                    if (WriteBTreeIndexV2) {
                        g.BTreeIndexV2.Reset();
                    }
                    if (g.WriteBTreeIndexV1) {
                        g.BTreeIndexV1.Reset();
                    }
                }
                FrameL.Reset();
                FrameS.Reset();
                Globs.Reset();
                for (auto& [_, writer] : ByKeyPrefixes) {
                    writer->Reset();
                }
                Slices.Reset();

                RegisteredGlobs.clear();

                for (auto& g : Groups) {
                    Y_ENSURE(g.FirstKeyIndexSize == 0);
                    Y_ENSURE(g.FirstKeyBTreeIndexSize == 0);
                    Y_ENSURE(g.LastKeyIndexSize == 0);
                }

                NextSliceFirstRowId = Max<TRowId>();
                NextSliceFirstKey = { };
                LastSliceBytes = 0;

                Phase = 0;
                Current = { };

                Y_ENSURE(!PrevPageLastKey);
                Y_ENSURE(!PrevPageData);
            }
        }

        TString MakeMetaBlob(bool last) const
        {
            NProto::TRoot proto;
            const auto& layout = Slots.GetLayout();

            proto.SetEpoch(Epoch.ToProto());

            if (auto *abi = proto.MutableEvol()) {
                ui32 head = ui32(NTable::ECompatibility::Head);

                if (Current.Small != Max<TPageId>())
                    head = Max(head, ui32(15) /* ELargeObj:Outer packed blobs */);

                if (!last || WriteStats.Parts > 0)
                    head = Max(head, ui32(20) /* Multiple part outputs */);

                if (!Current.FlatGroupIndexes.empty() || Current.BTreeGroupIndexes.size() > 1)
                    head = Max(head, ui32(26) /* Multiple column groups */);

                if (Current.Versioned)
                    head = Max(head, ui32(27) /* Versioned data present */);

                if (Current.TxIdStatsBuilder)
                    head = Max(head, ui32(28) /* Uncommitted deltas present */);

                if (Current.RowLocks)
                    head = Max(head, ui32(29) /* Persistent row locks present */);

                if (layout.SeparateDescriptorCollection)
                    head = Max(head, ui32(31) /* Separate descriptor page collection */);

                if (Current.ZstdCompressed)
                    head = Max(head, ui32(32) /* ZSTD compressed data pages */);

                if (layout.SeparateDescriptorCollection && Groups.size() > 1
                        && !layout.GroupIndexesInDescriptor && !layout.LegacyGroupIndexPlacement)
                    head = Max(head, NTable::SharedGroupIndexCollectionEvolution);

                if (Current.SavepointSeqNums)
                    head = Max(head, NTable::SavepointSeqNumPartEvolution /* Deltas with savepoint seq nums present */);

                abi->SetTail(head);
                abi->SetHead(ui32(NTable::ECompatibility::Edge));
            }

            if (auto *stat = proto.MutableStat()) {
                stat->SetBytes(Current.Bytes);
                stat->SetCoded(Current.Coded);
                stat->SetDrops(Current.Drops);
                stat->SetRows(Current.Rows);
                if (Current.RetainedErases > 0) {
                    stat->SetRetainedErases(Current.RetainedErases);
                }
                if (Current.HiddenRows > 0) {
                    stat->SetHiddenRows(Current.HiddenRows);
                    stat->SetHiddenDrops(Current.HiddenDrops);
                }
            }

            if (auto *lay = proto.MutableLayout()) {
                lay->SetScheme(Current.Scheme);

                if (Current.FlatIndex != Max<TPageId>())
                    lay->SetIndex(Current.FlatIndex);
                if (Current.Globs != Max<TPageId>())
                    lay->SetGlobs(Current.Globs);
                if (Current.Large != Max<TPageId>())
                    lay->SetLarge(Current.Large);
                if (Current.Small != Max<TPageId>())
                    lay->SetSmall(Current.Small);
                for (auto& [prefixLen, pageId] : Current.ByKeyPrefixPages) {
                    // For backward compatibility: also set legacy ByKey field for full-key bloom filters
                    if (prefixLen == Scheme->Groups[0].ColsKeyData.size()) {
                        lay->SetByKey(pageId);
                    }
                    auto* meta = lay->AddByKeyPrefixes();
                    meta->SetPageId(pageId);
                    meta->SetPrefixColumns(prefixLen);
                }

                for (TPageId page : Current.FlatGroupIndexes) {
                    lay->AddGroupIndexes(page);
                }
                for (TPageId page : Current.FlatHistoricIndexes) {
                    lay->AddHistoricIndexes(page);
                }
                if (layout.SeparateDescriptorCollection)
                    lay->SetSeparateDescriptorCollection(true);
                // Ordinary parts with both indexes in the leader's collection keep the original wire format.
                if (layout.SeparateDescriptorCollection || layout.KeyIndexInDescriptor)
                    lay->SetKeyIndexInDescriptor(layout.KeyIndexInDescriptor);
                if (layout.SeparateDescriptorCollection || layout.GroupIndexesInDescriptor)
                    lay->SetGroupIndexesInDescriptor(layout.GroupIndexesInDescriptor);

                if (WriteBTreeIndex) {
                    lay->SetBTreeIndexesFormatVersion(NPage::TBtreeIndexNode::FormatVersion);
                    for (bool history : {false, true}) {
                        for (auto meta : history ? Current.BTreeHistoricIndexes : Current.BTreeGroupIndexes) {
                            auto m = history ? lay->AddBTreeHistoricIndexes() : lay->AddBTreeGroupIndexes();
                            if (meta.HasRootV1()) {
                                m->SetRootPageId(meta.RootV1PageId());
                                m->SetLevelCount(meta.LevelCountV1);
                            }
                            if (meta.HasRootV2()) {
                                m->SetRootOffset(meta.RootV2.Offset.AsByteOffset());
                                m->SetRootSize(meta.RootV2.Size);
                                m->SetRootCrc32(meta.RootV2.Crc32);
                                m->SetLevelCountV2(meta.LevelCountV2);
                            }
                            m->SetIndexSize(meta.IndexSize);
                            m->SetDataSize(meta.GetDataSize());
                            m->SetGroupDataSize(meta.GetGroupDataSize());
                            m->SetRowCount(meta.GetRowCount());
                            m->SetErasedRowCount(meta.GetErasedRowCount());
                        }
                    }
                }

                if (Current.GarbageStats != Max<TPageId>()) {
                    lay->SetGarbageStats(Current.GarbageStats);
                }

                if (Current.TxIdStats != Max<TPageId>()) {
                    lay->SetTxIdStats(Current.TxIdStats);
                }
            }

            // There must have been at least one row
            Y_DEBUG_ABORT_UNLESS(Current.MinRowVersion <= Current.MaxRowVersion);

            if (Current.Versioned) {
                if (Current.MinRowVersion) {
                    auto* p = proto.MutableMinRowVersion();
                    p->SetStep(Current.MinRowVersion.Step);
                    p->SetTxId(Current.MinRowVersion.TxId);
                }
                if (Current.MaxRowVersion) {
                    auto* p = proto.MutableMaxRowVersion();
                    p->SetStep(Current.MaxRowVersion.Step);
                    p->SetTxId(Current.MaxRowVersion.TxId);
                }
            } else {
                // Unversioned parts must have min/max equal to zero
                Y_DEBUG_ABORT_UNLESS(!Current.MinRowVersion);
                Y_DEBUG_ABORT_UNLESS(!Current.MaxRowVersion);
            }

            TString blob;
            Y_PROTOBUF_SUPPRESS_NODISCARD proto.SerializeToString(&blob);

            return blob;
        }

        TPageLocation WritePage(TSharedData page, EPage type, ui32 slot)
        {
            NSan::CheckMemIsInitialized(page.data(), page.size());

            // Main page collection edge counts written descriptor pages and data of the main group, even in separate
            // page collections; NeedFlush adds estimated sizes of indexes of all groups wherever they are written
            if (slot == Slots.DescriptorSlot() || slot == Slots.DataSlot({ })) {
                Current.MainWritten += page.size();
            }

            return Pager.Write(std::move(page), type, slot);
        }

        void WriteInplace(TPageId page, TArrayRef<const char> body)
        {
            NSan::CheckMemIsInitialized(body.data(), body.size());

            Pager.WriteInplace(page, std::move(body));
        }

        TPageId WriteIfGetId(TSharedData page, EPage type, ui32 slot)
        {
            return page ? WriteGetId(std::move(page), type, slot) : Max<TPageId>();
        }

        TPageId WriteGetId(TSharedData page, EPage type, ui32 slot)
        {
            WritePage(std::move(page), type, slot);
            return Pager.GetLastWrittenPageId(slot);
        }

        void Save(TSharedData raw, NPage::TGroupId groupId) override
        {
            auto& g = groupId.Historic ? Histories[groupId.Index] : Groups[groupId.Index];

            if (groupId.IsMain()) {
                Y_ENSURE(Phase < 2, "Called twice on Finish(...)");
            }
            Y_ENSURE(raw, "Save(...) accepts only non-trivial blobs");

            if (auto dataPage = NPage::TDataPage(&raw)) {
                TSharedData keep; /* should preserve original data for Key */

                /* Need to extract first key from page. Just written key
                    columns may not hold EOp::Reset cells (and now this
                    isn't possible technically), thus there isn't required
                    TCellDefaults object for expanding defaults.
                 */

                Y_ENSURE(dataPage->Count, "Invalid EPage::DataPage blob");
                TPgSize flatKeyIndexSize = g.FirstKeyIndexSize;

                if (groupId.IsMain()) {
                    Y_DEBUG_ABORT_UNLESS(NextSliceFirstRowId != Max<TRowId>());

                    InitKey(Key, dataPage->Record(0), groupId);

                    if (CutIndexKeys) {
                        CutKey(groupId);
                        flatKeyIndexSize = WriteFlatIndex ? g.FlatIndex.CalcSize(Key) : 0;
                    }
                } else if (groupId.Index == 0) {
                    InitKey(Key, dataPage->Record(0), groupId);
                } else {
                    Key.clear();
                }

                if (CutIndexKeys && groupId.IsMain()) {
                    InitKey(PrevPageLastKey, dataPage->Record(dataPage->Count - 1), groupId);
                    // Note: keep page alive while we need PrevPageLastKey bytes
                    PrevPageData = raw;
                }

                Current.Bytes += raw.size(); /* before encoding */

                if (g.Codec != ECodec::Plain) {
                    keep = Encode(raw, g.Codec, g.CodecLevel, g.ForceCompression);
                    if (keep) {
                        std::swap(raw, keep);
                        Current.ZstdCompressed |= g.Codec == ECodec::ZSTD;
                    }
                }

                Current.Coded += raw.size(); /* after encoding */

                auto location = WritePage(raw, EPage::DataPage, g.DataSlot);
                auto page = Pager.GetLastWrittenPageId(g.DataSlot);

                if (WriteFlatIndex) {
                    // N.B. non-main groups have no key
                    Y_DEBUG_ABORT_UNLESS(g.FlatIndex.CalcSize(Key) == flatKeyIndexSize);

                    g.FlatIndex.Add(flatKeyIndexSize, Key, dataPage.BaseRow(), page);
                }

                if (WriteBTreeIndex) {
                    if (dataPage.BaseRow()) {
                        if (WriteBTreeIndexV2) {
                            g.BTreeIndexV2.AddKey(Key);
                        }
                        if (g.WriteBTreeIndexV1) {
                            g.BTreeIndexV1.AddKey(Key);
                        }
                    }
                    if (groupId.IsMain()) {
                        if (WriteBTreeIndexV2) {
                            g.BTreeIndexV2.AddChild(
                                NPage::TBtreeIndexNode::TChildV2{
                                    location.Offset, location.Size, location.Crc32, dataPage->Count, raw.size(),
                                    Current.BTreeGroupDataSize, Current.BTreeIndexErasedRowCount});
                        }
                        if (g.WriteBTreeIndexV1) {
                            g.BTreeIndexV1.AddChild(
                                {page, dataPage->Count, raw.size(), Current.BTreeGroupDataSize,
                                 Current.BTreeIndexErasedRowCount});
                        }
                        Current.BTreeGroupDataSize = 0;
                        Current.BTreeIndexErasedRowCount = 0;
                    } else {
                        if (WriteBTreeIndexV2) {
                            g.BTreeIndexV2.AddShortChild(
                                NPage::TBtreeIndexNode::TShortChildV2{
                                    location.Offset, location.Size, location.Crc32, dataPage->Count, raw.size()});
                        }
                        if (g.WriteBTreeIndexV1) {
                            g.BTreeIndexV1.AddShortChild({page, dataPage->Count, raw.size()});
                        }
                        // Note: group data size is approximate, includes only finished pages
                        Current.BTreeGroupDataSize += raw.size();
                    }
                    if (WriteBTreeIndexV2) {
                        g.BTreeIndexV2.Flush(Pager, g.IndexSlot);
                    }
                    if (g.WriteBTreeIndexV1) {
                        g.BTreeIndexV1.Flush(Pager, g.IndexSlot);
                    }
                }

                // N.B. hack to save the last row/key for the main group
                // SliceSize is wrong, but it's a hack for tests right now
                if (groupId.IsMain() && (NextSliceForce || Phase == 1 || Current.Bytes - LastSliceBytes >= SliceSize)) {
                    NextSliceForce = false;

                    TRowId lastRowId = dataPage.BaseRow() + dataPage->Count - 1;
                    InitKey(Key, dataPage->Record(dataPage->Count - 1), groupId);

                    SaveSlice(lastRowId, TSerializedCellVec(Key));

                    if (Phase == 1) {
                        if (WriteFlatIndex) {
                            Y_DEBUG_ABORT_UNLESS(g.FlatIndex.CalcSize(Key) == g.LastKeyIndexSize);
                            g.FlatIndex.Add(g.LastKeyIndexSize, Key, lastRowId, page);
                        }
                        Y_ENSURE(std::exchange(Phase, 2) == 1);
                        PrevPageLastKey.clear(); // new index will be started
                        PrevPageData = { };
                    }
                }

                g.FirstKeyIndexSize = 0;
                g.FirstKeyBTreeIndexSize = 0;
                g.LastKeyIndexSize = 0;
            }
        }

        TLargeObj Save(TRowId row, ui32 tag, const TGlobId &glob) override
        {
            return Register(row, tag, glob);
        }

        bool HasRelocatedBlob(ui32 tag, const TLogoBlobID& source) const override
        {
            return RelocatedGlobs.contains(std::pair{tag, source});
        }

        TLargeObj SaveLarge(TRowId row, ui32 tag, TArrayRef<const char> plain, const TLogoBlobID* source) override
        {
            if (source) {
                if (const auto* glob = RelocatedGlobs.FindPtr(std::pair{tag, *source})) {
                    return Register(row, tag, *glob);
                }
            }

            auto blob = NPage::TLabelWrapper::WrapString(plain, EPage::Opaque, 0);
            ui64 ref = Globs.Size(); /* is the current blob index */
            Current.BTreeGroupDataSize += blob.size();

            const auto glob = Pager.WriteLarge(std::move(blob), ref);
            if (source) {
                RelocatedGlobs.emplace(std::pair{tag, *source}, glob);
            }
            return Register(row, tag, glob);
        }

        TLargeObj SaveSmall(TRowId row, ui32 tag, TArrayRef<const char> plain) override
        {
            auto blob = NPage::TLabelWrapper::Wrap(plain, EPage::Opaque, 0);
            Current.Bytes += blob.size();
            Current.Coded += blob.size();

            FrameS.Put(row, tag, blob.size());

            Current.SmallWritten += blob.size();
            Current.BTreeGroupDataSize += blob.size();

            return { ELargeObj::Outer, Pager.WriteOuter(std::move(blob)) };
        }

        TLargeObj Register(TRowId row, ui32 tag, const TGlobId &glob)
        {
            ui32 ref;

            auto it = RegisteredGlobs.find(glob.Logo);
            if (it != RegisteredGlobs.end()) {
                // It's ok to reuse, as long as the glob is on the same row and column
                Y_ENSURE(row == it->second.Row && tag == it->second.Tag,
                    "Glob " << glob.Logo << " is on row " << row << " tag " << tag
                    << " but was on row " << it->second.Row << " tag " << it->second.Tag);

                ref = it->second.Ref;
            } else {
                FrameL.Put(row, tag, glob.Logo.BlobSize());

                ref = Globs.Put(glob);

                auto& registered = RegisteredGlobs[glob.Logo];
                registered.Row = row;
                registered.Tag = tag;
                registered.Ref = ref;
            }

            return { ELargeObj::Extern, ref };
        }

        TSharedData Encode(TArrayRef<const char> page, ECodec codec, ui32 codecLevel, bool force)
        {
            auto got = NPage::TLabelWrapper().Read(page, EPage::DataPage);

            Y_ENSURE(got == ECodec::Plain, "Page is already encoded");
            Y_ENSURE(got.Page.data() - page.data() == 16, "Page compression would change page header size");

            const NBlockCodecs::ICodec* codecImpl;
            if (codec == ECodec::ZSTD) {
                ZstdCodec.SetCompressionLevel(codecLevel);
                codecImpl = &ZstdCodec;
            } else {
                codecImpl = NPage::GetBlockCodec(codec);
            }
            auto size = codecImpl->MaxCompressedLength(got.Page);

            TSharedData out = TSharedData::Uninitialized(size + 16 /* label */);

            size = codecImpl->Compress(got.Page, out.mutable_begin() + 16);

            auto trimmed = out.TrimBack(size + 16 /* label */);
            if (trimmed >= out.size()) {
                // Make a hard copy and avoid wasting space in caches
                out = TSharedData::Copy(out);
            }

            if (!force && out.size() + (page.size() >> 3) > page.size()) {
                return { }; /* Compressed page is almost the same in size */
            } else {
                auto label = ReadUnaligned<NPage::TLabel>(page.begin());

                Y_ENSURE(label.IsExtended(), "Expected an extended label");

                auto ext = ReadUnaligned<NPage::TLabelExt>(page.begin() + 8);

                ext.Codec = codec;

                WriteUnaligned<NPage::TLabel>(out.mutable_begin(), NPage::TLabel::Encode(label.Type, label.Format, out.size()));
                WriteUnaligned<NPage::TLabelExt>(out.mutable_begin() + 8, ext);

                NSan::CheckMemIsInitialized(out.data(), out.size());

                return out;
            }
        }

        void InitKey(TStackVec<TCell, 16>& key, const NPage::TDataPage::TRecord* record, NPage::TGroupId groupId)
        {
            const auto& layout = Scheme->GetLayout(groupId);
            key.resize(layout.ColsKeyData.size());
            for (const auto &info: layout.ColsKeyData) {
                key[info.Key] = record->Cell(info);
            }
        }

        void CutKey(NPage::TGroupId groupId)
        {
            if (!PrevPageLastKey) {
                return;
            }

            Y_ENSURE(PrevPageLastKey.size() == Key.size());

            const auto& layout = Scheme->GetLayout(groupId);
            
            TPos it;
            for (it = 0; it < Key.size(); it++) {
                if (CompareTypedCells(PrevPageLastKey[it], Key[it], layout.KeyTypes[it]) != 0) {
                    break;
                }
            }

            Y_ENSURE(it < Key.size(), "All keys should be different");

            if (!layout.Columns[it].IsFixed && IsCharPointerType(layout.KeyTypes[it].GetTypeId())) {
                auto &prevCell = PrevPageLastKey[it];
                auto &cell = Key[it];

                Y_ENSURE(!cell.IsNull(), "Keys should be in ascendic order");

                size_t index;
                for (index = 0; index < Min(prevCell.Size(), cell.Size()); index++) {
                    if (prevCell.AsBuf()[index] != cell.AsBuf()[index]) {
                        break;
                    }
                }

                index++; // last taken symbol

                if (layout.KeyTypes[it].GetTypeId() == NKikimr::NScheme::NTypeIds::Utf8) {
                    while (index < cell.Size() && ((u_char)cell.AsBuf()[index] >> 6) == 2) {
                        // skip tail character bits
                        index++;
                    }
                }

                if (index < cell.Size()) {
                    Key[it] = TCell(cell.Data(), index);
                }
            }

            for (it++; it < Key.size(); it++) {
                Key[it] = TCell();
            }
        }

        constexpr bool IsCharPointerType(NKikimr::NScheme::TTypeId typeId) {
            // Note: we don't cut Json/Yson/JsonDocument/DyNumber as will lead to invalid shard bounds
            switch (typeId) {
                case NKikimr::NScheme::NTypeIds::String:
                case NKikimr::NScheme::NTypeIds::String4k:
                case NKikimr::NScheme::NTypeIds::String2m:
                case NKikimr::NScheme::NTypeIds::Utf8:
                    return true;
            }

            return false;
        }

        void SaveSlice(TRowId lastRowId, TSerializedCellVec lastKey)
        {
            Y_ENSURE(NextSliceFirstRowId != Max<TRowId>());
            Y_ENSURE(NextSliceFirstRowId <= lastRowId);
            if (!Slices) {
                Slices = new TSlices;
            }
            Slices->emplace_back(
                std::move(NextSliceFirstKey),
                std::move(lastKey),
                NextSliceFirstRowId,
                lastRowId,
                true /* first key inclusive */,
                true /* last key inclusive */);
            NextSliceFirstRowId = Max<TRowId>();
            LastSliceBytes = Current.Bytes;
        }

    private:
        const bool Final = false;
        const bool CutIndexKeys;
        const bool WriteBTreeIndexV1;
        const bool WriteBTreeIndexV2;
        const bool WriteBTreeIndex;  /* any b-tree index is written */
        const bool WriteFlatIndex;
        const TEpoch Epoch;
        const ui64 SliceSize;
        const ui64 MainPageCollectionEdge;
        const ui64 SmallPageCollectionEdge;
        NPage::IKeySpace* const UnderlayMask;
        NPage::ISplitKeys* const SplitKeys;
        const TRowVersion MinRowVersion;
        const TPartSlots Slots;
        const TIntrusiveConstPtr<TPartScheme> Scheme;

        NPage::TZstdPageCodec ZstdCodec;
        IPageWriter& Pager;
        NPage::TFrameWriter FrameL; /* Large blobs inverted index   */
        NPage::TFrameWriter FrameS; /* Packed blobs inverted index */
        NPage::TExtBlobsWriter Globs;
        TVector<std::pair<ui32, THolder<NBloom::IWriter>>> ByKeyPrefixes;
        TWriteStats WriteStats;
        TStackVec<TCell, 16> Key;
        TStackVec<TCell, 16> PrevPageLastKey;
        TSharedData PrevPageData;
        ui32 Phase = 0; // 0 - writing rows, 1 - flushing current page collection, 2 - flushed current page collection

        struct TRegisteredGlob {
            TRowId Row;
            ui32 Tag;
            ui32 Ref;
        };

        THashMap<TLogoBlobID, TRegisteredGlob> RegisteredGlobs;
        // Retained versions of the current key may refer to the same original blob.
        THashMap<std::pair<ui32, TLogoBlobID>, TGlobId> RelocatedGlobs;

        struct TGroupState {
            const bool ForceCompression;
            const ECodec Codec;
            const ui32 CodecLevel;
            const ui32 DataSlot;
            const ui32 IndexSlot;

            NPage::TDataPageWriter Data;
            NPage::TFlatIndexWriter FlatIndex;

            using TBtreeIndexBuilderV1 = NPage::TBtreeIndexBuilder<NPage::TBtreeIndexNode::TChild>;
            using TBtreeIndexBuilderV2 = NPage::TBtreeIndexBuilder<NPage::TBtreeIndexNode::TChildV2>;

            TBtreeIndexBuilderV1 BTreeIndexV1;
            TBtreeIndexBuilderV2 BTreeIndexV2;
            const bool WriteBTreeIndexV1; // V1 is written: as primary (V1 mode) or shadow (V2 mode)

            NPage::TDataPageWriter::TSizeInfo NextDataSize;
            TPgSize NextIndexSize;
            TPgSize NextBTreeIndexSize;

            TPgSize FirstKeyIndexSize = 0;
            TPgSize FirstKeyBTreeIndexSize = 0;
            TPgSize LastKeyIndexSize = 0;

            TGroupState(const TIntrusiveConstPtr<TPartScheme>& scheme, const NPage::TConf& conf, TTagsRef tags,
                        NPage::TGroupId groupId, const TPartSlots& slots)
                : ForceCompression(conf.Groups[groupId.Index].ForceCompression)
                , Codec(conf.Groups[groupId.Index].Codec)
                , CodecLevel(conf.Groups[groupId.Index].CodecLevel)
                , DataSlot(slots.DataSlot(groupId))
                , IndexSlot(slots.IndexSlot(groupId))
                , Data(scheme, conf, tags, groupId)
                , FlatIndex(scheme, conf, groupId)
                , BTreeIndexV1(scheme, groupId, conf.Groups[groupId.Index].BTreeIndexNodeTargetSize,
                               conf.Groups[groupId.Index].BTreeIndexNodeKeysMin,
                               conf.Groups[groupId.Index].BTreeIndexNodeKeysMax)
                , BTreeIndexV2(scheme, groupId, conf.Groups[groupId.Index].BTreeIndexNodeTargetSize,
                               conf.Groups[groupId.Index].BTreeIndexNodeKeysMin,
                               conf.Groups[groupId.Index].BTreeIndexNodeKeysMax)
                , WriteBTreeIndexV1(conf.WriteBTreeIndexV1)
            {
            }
        };

        TDeque<TGroupState> Groups;
        TDeque<TGroupState> Histories;

        struct TKeyState {
            TCellsRef Key;
            TRowVersion LastVersion = TRowVersion::Max();
            TRowVersion LastWritten = TRowVersion::Max();
            TRowId RowId = Max<TRowId>();
            ui32 WrittenDeltas = 0;
            ui32 Written = 0;
            bool Final = false;
            bool DelayedErase = false;
            ELockMode LockMode = ELockMode::None;
            ui64 LockTxId = 0;
        };

        TKeyState KeyState;
        TRowState EraseRowState;

        struct TCurrent {
            ui64 Rows = 0;
            ui64 Drops = 0;
            ui64 Bytes = 0;
            ui64 Coded = 0;
            ui64 HiddenRows = 0;
            ui64 HiddenDrops = 0;
            ui64 RetainedErases = 0;
            ui64 BTreeIndexErasedRowCount = 0;
            ui64 BTreeGroupDataSize = 0;

            // doesn't include written B-Tree index bytes
            ui64 MainWritten = 0; // see WritePage
            ui64 SmallWritten = 0;

            ui64 HistoryWritten = 0;

            TVector<TPageId> FlatGroupIndexes;
            TVector<TPageId> FlatHistoricIndexes;
            TVector<NPage::TBtreeIndexMeta> BTreeGroupIndexes;
            TVector<NPage::TBtreeIndexMeta> BTreeHistoricIndexes; 
            TPageId FlatIndex = Max<TPageId>();
            TPageId Scheme = Max<TPageId>();
            TPageId Large = Max<TPageId>();
            TPageId Small = Max<TPageId>();
            TPageId Globs = Max<TPageId>();
            TVector<std::pair<ui32, TPageId>> ByKeyPrefixPages; // {prefixLen, pageId}
            TPageId GarbageStats = Max<TPageId>();
            TPageId TxIdStats = Max<TPageId>();

            TRowVersion MinRowVersion = TRowVersion::Max();
            TRowVersion MaxRowVersion = TRowVersion::Min();

            NPage::TGarbageStatsBuilder GarbageStatsBuilder;

            NPage::TTxIdStatsBuilder TxIdStatsBuilder;
            ui64 DeltaRows = 0;

            bool Versioned = false;
            bool RowLocks = false;
            bool SavepointSeqNums = false;
            bool ZstdCompressed = false;
        } Current;

        TIntrusivePtr<TSlices> Slices;

        const TSharedData SchemeData;

        TRowId NextSliceFirstRowId = Max<TRowId>();
        TSerializedCellVec NextSliceFirstKey;
        ui64 LastSliceBytes = 0;
        bool NextSliceForce = false;
    };

}}
