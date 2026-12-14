#pragma once

#include "flat_scan_iface.h"
#include "flat_scan_spent.h"
#include "flat_saved_row.h"
#include "flat_writer_bundle.h"
#include "flat_compaction_outputs.h"
#include "flat_sausage_chop.h"
#include "flat_row_misc.h"
#include "flat_part_writer.h"
#include "flat_part_loader.h"
#include "util_fmt_abort.h"
#include "util_fmt_logger.h"
#include "util_fmt_desc.h"
#include "util_basics.h"
#include "flat_comp.h"
#include "flat_executor_misc.h"
#include "flat_bio_stats.h"
#include "flat_transaction_pages.h"
#include "shared_sausagecache.h"
#include "util_channel.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/fulltext.h>
#include <ydb/core/base/table_index.h>
#include <ydb/library/actors/core/actor.h>

#include <bitset>
#include <variant>

namespace NKikimr {
namespace NTabletFlatExecutor {

    struct TProdCompact: public IDestructable {
        struct TResult {
            NTable::TPartView Part;
            TDeque<NTable::TScreen::THole> Growth;
            ui32 OutputId = 0;
        };

        using TResults = TDeque<TResult>;

        TProdCompact(bool ok, ui32 step, THolder<NTable::TCompactionParams> params,
                TVector<ui32>&& yellowMoveChannels,
                TVector<ui32>&& yellowStopChannels)
            : Success(ok)
            , Step(step)
            , Params(std::move(params))
            , YellowMoveChannels(std::move(yellowMoveChannels))
            , YellowStopChannels(std::move(yellowStopChannels))
        {

        }

        static THolder<NTable::TCompactionResult> MakeCompactionResult(const TResults& results) {
            auto result = MakeHolder<NTable::TCompactionResult>(
                results ? results.front().Part.Epoch() : NTable::TEpoch::Max(), results.size());
            for (const auto& output : results) {
                result->Parts.emplace_back(output.Part);
                Y_ENSURE(result->PartOutputIds.emplace(output.Part->Label, output.OutputId).second);
            }
            return result;
        }

        bool Success = false;
        std::exception_ptr Exception;
        ui32 Step = Max<ui32>();
        TResults Results;
        TVector<TIntrusiveConstPtr<NTable::TTxStatusPart>> TxStatus;
        THolder<NTable::TCompactionParams> Params;
        TVector<ui32> YellowMoveChannels;
        TVector<ui32> YellowStopChannels;
    };

    class TFulltextCompact {
        using ELockMode = NTable::ELockMode;
        using TScheme = NTable::TRowScheme;
        using TRow = NTable::TRowState;
        using TPartWriter = NTable::TPartWriter;

        // Per-key buffer for fulltext compaction
        struct TFtKeyBuf {
            // Part of the key (Gen + MaxId). Current token is stored outside
            NTableIndex::NFulltext::TGen Gen = 0;
            ui64 MaxId = 0;

            // Lock (if any)
            ELockMode LockMode = ELockMode::None;
            ui64 LockTxId = 0;

            // Deltas
            struct TDelta { ui64 TxId; NTable::TSavedRow Row; };
            TVector<TDelta> SavedDeltas;
            TVector<ui64> SavedDeltaOrder;

            // Committed versions (descending order)
            struct TVersion {
                TRowVersion Ver;
                NTable::TSavedRow Row;
                bool Added = true;
                TString Segment;
            };
            TVector<TVersion> Versions;

            bool IsMergeable(TRowVersion minVer) const {
                if (SavedDeltas.size() > 0 || LockMode != ELockMode::None || Versions.empty()) {
                    return false;
                }
                for (const auto& v : Versions) {
                    if (v.Ver > minVer) {
                        return false;
                    }
                }
                return true;
            }

            bool IsErased() const {
                return Versions.empty() || Versions[0].Row.Op == NTable::ERowOp::Erase;
            }
        };

        struct TFtSegment {
            ui64 MaxId;
            TVector<ui8> Buf;

            TFtSegment(NFulltext::TDeltaWriter& wr):
                MaxId(wr.GetMaxId()),
                Buf(wr.GetBuf().begin(), wr.GetBuf().end()) {
            }
        };

        // Fulltext compaction state
        TSerializedCellVec FtCurrentPrefix;
        TString FtCurrentToken;
        TVector<TFtKeyBuf> FtTokenBuf;  // all keys for current token
        TFtKeyBuf FtCurKey;             // key currently being built
        ui32 PrefixSize = 0;            // prefix column count
        ui32 FtAddedPos = 0;            // position of __ydb_added in Scheme->Cols
        ui32 FtSegmentPos = 0;          // position of __ydb_segment in Scheme->Cols
        TVector<ui32> FtKeyColPos;      // keyOrder -> Cols position
        TRowVersion FtMinRowVersion;
        bool FtMergerStarted = false;
        bool AbortMerge = false;
        bool GuardMerge = false;
        // Gen of initial build rows and the max gen of the current token's epoch. Legacy indexes
        // use Max and the sum merge, new indexes use NewBuildGen and the gen-priority merge.
        ui64 FtGenMax = std::numeric_limits<NTableIndex::NFulltext::TGen>::max();
        bool FtGenEpochKnown = false;
        ui64 AddedGen = 0;
        size_t AddedDeltas = 0;
        NFulltext::TMultiDeltaReader FtMerger;
        NFulltext::TDeltaWriter FtWriter;
        // We have to preserve delete markers (removed segments) on non-final compaction (!Conf->Params->IsFinal)
        ui64 RemovedGen = 0;
        size_t RemovedDeltas = 0;
        NFulltext::TDeltaWriter RemovedWriter;
        TVector<TFtSegment> RemovedSegments, AddedSegments;

        const TCompactCfg* Conf;
        TIntrusiveConstPtr<TScheme> Scheme;
        TIntrusivePtr<TPartWriter> Writer;

        TFulltextCompact(const TCompactCfg* conf, TIntrusiveConstPtr<TScheme> scheme, TIntrusivePtr<TPartWriter> writer):
            Conf(conf), Scheme(scheme), Writer(writer) {
            // Resolve column positions for fulltext columns
            auto* addedInfo = Scheme->ColInfo(Conf->FulltextAddedTag);
            auto* segmentInfo = Scheme->ColInfo(Conf->FulltextSegmentTag);
            FtAddedPos = addedInfo->Pos;
            FtSegmentPos = segmentInfo->Pos;
            // Build key column position map (keyOrder -> Cols position)
            for (const auto& col : Scheme->Cols) {
                if (col.IsKey()) {
                    if (col.Key >= FtKeyColPos.size()) {
                        FtKeyColPos.resize(col.Key + 1);
                    }
                    FtKeyColPos[col.Key] = col.Pos;
                }
            }
            Y_ENSURE(FtKeyColPos.size() >= 3);
            PrefixSize = FtKeyColPos.size()-3;
            FtMinRowVersion = Conf->Outputs.front().Layout.MinRowVersion;
            FtMerger.SetIdempotent(AppData()->FeatureFlags.GetEnableFulltextIdempotentCompaction());
        }

    public:
        static std::unique_ptr<TFulltextCompact> Init(TCompactCfg* conf, TIntrusiveConstPtr<TScheme> scheme, TIntrusivePtr<TPartWriter> writer)
        {
            // Resolve column positions for fulltext columns
            auto* addedInfo = scheme->ColInfo(conf->FulltextAddedTag);
            auto* segmentInfo = scheme->ColInfo(conf->FulltextSegmentTag);
            if (addedInfo && segmentInfo) {
                return std::unique_ptr<TFulltextCompact>(new TFulltextCompact(conf, scheme, writer));
            }
            // Columns not found, fall back to normal compaction
            return nullptr;
        }

        void BeginKey(TArrayRef<const TCell> key)
        {
            // Check if token changed
            Y_ENSURE(key.size() == FtKeyColPos.size());
            TStringBuf newToken = !key[PrefixSize].IsNull() ? key[PrefixSize].AsBuf() : TStringBuf();
            TSerializedCellVec newPrefix(key.Slice(0, PrefixSize));
            if (newToken != FtCurrentToken || !TCellVectorsEquals{}(newPrefix.GetCells(), FtCurrentPrefix.GetCells())) {
                FlushFulltextToken();
                FtCurrentPrefix = std::move(newPrefix);
                FtCurrentToken = TString(newToken);
                FtGenEpochKnown = false;
            }

            // Start buffering a new key (DON'T call Writer->BeginKey)
            FtCurKey = {};
            FtCurKey.Gen = key[PrefixSize+1].AsValue<NTableIndex::NFulltext::TGen>();
            if (!FtGenEpochKnown) {
                FtGenMax = NTableIndex::NFulltext::IsLegacyGen(FtCurKey.Gen)
                    ? std::numeric_limits<NTableIndex::NFulltext::TGen>::max()
                    : NTableIndex::NFulltext::NewBuildGen;
                FtGenEpochKnown = true;
            } else if (!NTableIndex::NFulltext::IsLegacyGen(FtCurKey.Gen)) {
                // A mixed token (should not happen for a single index) is merged with gen priority.
                FtGenMax = NTableIndex::NFulltext::NewBuildGen;
            }
            FtCurKey.MaxId = Conf->FulltextKeySize == 8
                ? key[PrefixSize+2].AsValue<ui64>()
                : key[PrefixSize+2].AsValue<ui32>();
        }

        void SetLock(ELockMode mode, ui64 txId)
        {
            FtCurKey.LockMode = mode;
            FtCurKey.LockTxId = txId;
        }

        void SaveDeltas(THashMap<ui64, TRow>& Deltas, TSmallVec<ui64>& DeltasOrder)
        {
            if (!Deltas.empty()) {
                // FIXME: Maybe save as is
                for (ui64 txId : DeltasOrder) {
                    auto it = Deltas.find(txId);
                    Y_ENSURE(it != Deltas.end());
                    auto& d = FtCurKey.SavedDeltas.emplace_back();
                    d.TxId = txId;
                    d.Row.Save(it->second);
                }
                FtCurKey.SavedDeltaOrder = TVector<ui64>(DeltasOrder.begin(), DeltasOrder.end());
                Deltas.clear();
                DeltasOrder.clear();
            }
        }

        void SaveVersion(const TRow &row, TRowVersion &rowVersion)
        {
            auto& ver = FtCurKey.Versions.emplace_back();
            ver.Ver = rowVersion;
            ver.Row.Save(row);
            if (row.GetRowState() != NTable::ERowOp::Erase) {
                const auto& addedCell = row.Get(FtAddedPos);
                if (!addedCell.IsNull() && addedCell.Size() >= 1) {
                    ver.Added = *reinterpret_cast<const bool*>(addedCell.Data());
                }
                const auto& segCell = row.Get(FtSegmentPos);
                if (!segCell.IsNull()) {
                    ver.Segment = TString(segCell.Data(), segCell.Size());
                }
            }
        }

        void EndKey()
        {
            // Fulltext segments are merged only on final compaction. A non-final merge may
            // rewrite a document's generation to a newer generation from another document in
            // the same token, making it override an unseen (uncommitted or still in another
            // part) delete/update with an intermediate generation.
            if (!Conf->Params->IsFinal) {
                ReplayKey(FtCurKey);
                FtCurKey = {};
                return;
            }

            if (FtCurKey.Gen != FtGenMax) {
                Y_ENSURE(!FtMergerStarted);
                if (!FtCurKey.IsMergeable(FtMinRowVersion)) {
                    ReplayKey(FtCurKey);
                } else {
                    // Add current key to the per-token buffer
                    FtTokenBuf.push_back(std::move(FtCurKey));
                }
            } else {
                // Gen==MAX keys are usually always mergeable because they always originate
                // either from the index build process or from the previous compaction.
                // The user may enable a feature flag and insert them into the fulltext index table
                // manually, but then we assume he's OK with the fact he can easily break compaction
                // and knows what he does.
                if (FtTokenBuf.empty() || !FtCurKey.IsMergeable(FtMinRowVersion)) {
                    // Abort compaction with non-mergeable gen==max keys - the user is modifying the table manually!
                    // (We can't compact correctly because they may be interleaved with our output keys)
                    for (auto& key: FtTokenBuf) {
                        ReplayKey(key);
                    }
                    ReplayKey(FtCurKey);
                    FtTokenBuf.clear();
                } else if (FtCurKey.IsErased()) {
                    // Skip erased gen==max keys at the final level
                } else {
                    StartFulltextMerge();
                    const auto& ver = FtCurKey.Versions[0];
                    FtMerger.Add(ver.Added, FtGenMax, TConstArrayRef<ui8>((const ui8*)ver.Segment.data(), ver.Segment.size()));
                    // Try to merge up to MaxId
                    FtMerger.SetMaxId(FtCurKey.MaxId);
                    FtMerger.Start();
                    ui64 docId = 0;
                    ui32 freq = 0;
                    while (FtMerger.ReadPositive(docId, freq)) {
                        FtWriter.Add(docId, freq);
                        if (FtWriter.GetCount() >= Conf->FulltextMaxSegment) {
                            // Flush current segment
                            // It's the final level, so we don't have to preserve deltas here
                            WriteFulltextSegment(FtWriter.GetMaxId(), FtWriter.GetBuf(), true, FtGenMax);
                            FtWriter.Reset(Conf->FulltextWithRelevance, Conf->FulltextKeySigned);
                        }
                    }
                    FtMerger.Stop();
                    FtMerger.SetMaxId(Conf->FulltextKeySigned ? INT64_MAX : UINT64_MAX);
                    FtMerger.Pop();
                    // Less than FulltextMaxSegment documents may be left in Writer
                }
            }
            FtCurKey = {};
        }

        // Replay a buffered key through Writer as-is (pass-through)
        void ReplayKey(const TFtKeyBuf& key) {
            TSmallVec<TCell> cells(FtCurrentPrefix.GetCells().begin(), FtCurrentPrefix.GetCells().end());
            cells.emplace_back(FtCurrentToken);
            cells.emplace_back(TCell::Make(key.Gen));
            cells.emplace_back((const char*)&key.MaxId, Conf->FulltextKeySize);
            Writer->BeginKey(cells);

            if (key.LockMode != ELockMode::None) {
                Writer->AddKeyLock(key.LockMode, key.LockTxId);
            }

            for (ui64 txId : key.SavedDeltaOrder) {
                for (const auto& d : key.SavedDeltas) {
                    if (d.TxId == txId) {
                        NTable::TRowState rs;
                        d.Row.Restore(rs);
                        Writer->AddKeyDelta(rs, txId);
                        break;
                    }
                }
            }

            for (const auto& v : key.Versions) {
                NTable::TRowState rs;
                v.Row.Restore(rs);
                TRowVersion ver = v.Ver;
                Writer->AddKeyVersion(rs, ver);
            }

            Writer->EndKey();
        }

        void WriteFulltextSegment(ui64 maxId, TConstArrayRef<ui8> segBuf, bool added, NTableIndex::NFulltext::TGen gen) {
            // Build key cells: (token, gen, maxId) — gen before maxId
            TSmallVec<TCell> keyCells(FtCurrentPrefix.GetCells().begin(), FtCurrentPrefix.GetCells().end());
            keyCells.push_back(TCell(FtCurrentToken.data(), FtCurrentToken.size()));
            keyCells.push_back(TCell::Make(gen));
            keyCells.push_back(TCell((const char*)&maxId, Conf->FulltextKeySize));

            // Build row state with ALL columns
            NTable::TRowState rs(Scheme->Cols.size());
            rs.Touch(NTable::ERowOp::Upsert);

            // Set key columns from key cells
            for (size_t k = 0; k < keyCells.size() && k < FtKeyColPos.size(); k++) {
                rs.Set(FtKeyColPos[k], NTable::ECellOp::Set, keyCells[k]);
            }

            // Set __ydb_added
            rs.Set(FtAddedPos, NTable::ECellOp::Set, TCell::Make(added));

            // Set __ydb_segment = merged segment data
            rs.Set(FtSegmentPos, NTable::ECellOp::Set, TCell((const char*)segBuf.data(), segBuf.size()));

            Writer->BeginKey(keyCells);
            Writer->AddKeyVersion(rs, FtMinRowVersion);
            Writer->EndKey();
        }

        void StartFulltextMerge() {
            if (FtMergerStarted) {
                return;
            }
            FtMergerStarted = true;
            AbortMerge = false;
            GuardMerge = false;
            FtMerger.Reset(Conf->FulltextWithRelevance, Conf->FulltextKeySigned);
            AddedDeltas = 0;
            RemovedDeltas = 0;
            AddedGen = FtGenMax;
            RemovedGen = FtGenMax;
            auto forEachMergeable = [this](auto&& callback) {
                for (const auto& key: FtTokenBuf) {
                    if (!key.IsMergeable(FtMinRowVersion)) {
                        // Non-final mode, non-mergeable keys will be interleaved with AddedGen/RemovedGen
                        continue;
                    }
                    const auto& ver = key.Versions[0];
                    if (ver.Row.Op == NTable::ERowOp::Erase || ver.Segment.empty()) {
                        // Skip erased keys
                        continue;
                    }
                    callback(key, ver);
                }
            };
            // Generations are needed to decide whether the merge is allowed at all, so count them first
            forEachMergeable([this](const auto& key, const auto& ver) {
                if (Conf->Params->IsFinal || ver.Added) {
                    if (!Conf->Params->IsFinal && AddedGen > key.Gen) {
                        AddedGen = key.Gen;
                    }
                    AddedDeltas++;
                } else {
                    if (RemovedGen > key.Gen) {
                        RemovedGen = key.Gen;
                    }
                    RemovedDeltas++;
                }
            });
            if (!Conf->Params->IsFinal &&
                ((AddedDeltas > 0 && AddedGen == std::numeric_limits<NTableIndex::NFulltext::TGen>::max()) ||
                (RemovedDeltas > 0 && RemovedGen == std::numeric_limits<NTableIndex::NFulltext::TGen>::max())))
            {
                // We'd produce differently sliced base (gen==max) segments, or a removed segment with gen==max.
                // The second case is forbidden, and the first one may then intersect with other base segments
                // and break compaction. Replay keys as is in these cases until the final compaction.
                AbortMerge = true;
                return;
            }
            forEachMergeable([this](const auto&, const auto& ver) {
                FtMerger.Add(ver.Added, key.Gen, TConstArrayRef<ui8>((const ui8*)ver.Segment.data(), ver.Segment.size()));
            });
            if (Conf->Params->IsFinal) {
                RemovedGen = AddedGen = FtGenMax;
            } else if (AddedDeltas > 0 && RemovedDeltas > 0 && AddedGen < RemovedGen) {
                // Make sure AddedGen is always > RemovedGen -- because if we have only 1
                // added segment with gen=max on non-final level, we want to preserve its gen=max
                auto tmp = AddedGen;
                AddedGen = RemovedGen;
                RemovedGen = tmp;
            }
            FtWriter.Reset(Conf->FulltextWithRelevance, Conf->FulltextKeySigned);
            RemovedWriter.Reset(Conf->FulltextWithRelevance, Conf->FulltextKeySigned);
        }

        // Flush all buffered keys for the current token
        void FlushFulltextToken() {
            if (FtTokenBuf.empty()) {
                return;
            }

            // Flush remaining lists. Set GuardMerge when AbortMerge is possible
            StartFulltextMerge();
            GuardMerge = !Conf->Params->IsFinal && !Conf->FulltextWithRelevance
                && (AddedDeltas >= 2 || RemovedDeltas >= 2);
            if (GuardMerge && !AbortMerge) {
                FlushSegments();
            }
            if (AbortMerge) {
                for (const auto& key: FtTokenBuf) {
                    ReplayKey(key);
                }
            } else {
                for (const auto& key: FtTokenBuf) {
                    if (!key.IsMergeable(FtMinRowVersion) && key.Gen < RemovedGen && key.Gen < AddedGen) {
                        ReplayKey(key);
                    }
                }
                if (RemovedDeltas > 0) {
                    if (!GuardMerge) {
                        // Merge now so that removed segments are written before added
                        FlushSegments();
                    }
                    for (auto& seg: RemovedSegments) {
                        WriteFulltextSegment(seg.MaxId, seg.Buf, false, RemovedGen);
                    }
                    if (RemovedWriter.GetCount() > 0) {
                        WriteFulltextSegment(RemovedWriter.GetMaxId(), RemovedWriter.GetBuf(), false, RemovedGen);
                    }
                }
                for (const auto& key: FtTokenBuf) {
                    if (!key.IsMergeable(FtMinRowVersion) && key.Gen > RemovedGen && key.Gen < AddedGen) {
                        ReplayKey(key);
                    }
                }
                if (RemovedDeltas == 0 && !GuardMerge) {
                    // No removed segments: stream merged additions without buffering
                    FlushSegments();
                }
                for (auto& seg: AddedSegments) {
                    WriteFulltextSegment(seg.MaxId, seg.Buf, true, AddedGen);
                }
                if (FtWriter.GetCount() > 0) {
                    WriteFulltextSegment(FtWriter.GetMaxId(), FtWriter.GetBuf(), true, AddedGen);
                }
                for (const auto& key: FtTokenBuf) {
                    if (!key.IsMergeable(FtMinRowVersion) && key.Gen > AddedGen) {
                        ReplayKey(key);
                    }
                }
            }

            FtMergerStarted = false;
            AbortMerge = false;
            GuardMerge = false;
            RemovedSegments.clear();
            AddedSegments.clear();
            FtMerger.Reset(Conf->FulltextWithRelevance, Conf->FulltextKeySigned);
            FtWriter.Reset(Conf->FulltextWithRelevance, Conf->FulltextKeySigned);
            RemovedWriter.Reset(Conf->FulltextWithRelevance, Conf->FulltextKeySigned);
            FtTokenBuf.clear();
        }

        void FlushSegments() {
            ui64 docId = 0;
            i64 freq = 0;
            FtMerger.Start();
            while (FtMerger.Read(docId, freq)) {
                if (!Conf->Params->IsFinal && !Conf->FulltextWithRelevance && (freq >= 2 || freq <= -2)) {
                    // Multiple additions of the same document can't be represented in a segment
                    // without frequency, so replay keys instead of merging them
                    // Compaction may hit it in edge cases when the addition and the deletion
                    // land in different SSTs
                    AbortMerge = true;
                    return;
                }
                if (freq > 0) {
                    Y_ENSURE(freq <= Max<ui32>(), "Merged fulltext frequency exceeds ui32");
                    FtWriter.Add(docId, (ui32)freq);
                    if (FtWriter.GetCount() >= Conf->FulltextMaxSegment) {
                        if (GuardMerge || RemovedDeltas > 0) {
                            AddedSegments.emplace_back(FtWriter);
                        } else {
                            WriteFulltextSegment(FtWriter.GetMaxId(), FtWriter.GetBuf(), true, AddedGen);
                        }
                        FtWriter.Reset(Conf->FulltextWithRelevance, Conf->FulltextKeySigned);
                    }
                } else if (RemovedDeltas > 0) {
                    // Flush negative frequencies only on non-final compaction
                    Y_ENSURE((-freq) <= Max<ui32>(), "Merged fulltext frequency exceeds ui32");
                    RemovedWriter.Add(docId, (ui32)-freq);
                    if (RemovedWriter.GetCount() >= Conf->FulltextMaxSegment) {
                        RemovedSegments.emplace_back(RemovedWriter);
                        RemovedWriter.Reset(Conf->FulltextWithRelevance, Conf->FulltextKeySigned);
                    }
                }
            }
        }
    };

    class TOpsCompact: private NActors::TActorWithExceptionHandler<::NActors::IActorCallback>, public NTable::IVersionScan {
        using TEvPut = TEvBlobStorage::TEvPut;
        using TEvPutResult = TEvBlobStorage::TEvPutResult;
        using ELockMode = NTable::ELockMode;
        using TScheme = NTable::TRowScheme;
        using TStorage = TIntrusivePtr<TTabletStorageInfo>;
        using TEventHandlePtr = TAutoPtr<::NActors::IEventHandle>;
        using ELnLev = NUtil::ELnLev;

    public:
        constexpr static ui64 MaxFlight = 20ll * (1ll << 20);

        TOpsCompact(TActorId owner, TLogoBlobID mask, TAutoPtr<TCompactCfg> conf,
                THolder<ICompactionRouter> router)
            : TActorWithExceptionHandler(static_cast<TReceiveFunc>(&TOpsCompact::Inbox), NKikimrServices::TActivity::OPS_COMPACT_A)
            , Mask(mask)
            , Owner(owner)
            , Conf(std::move(conf))
            , TierAware(Conf->Params->Mode == NTable::TCompactionParams::EMode::TierAware)
            , Outputs(Mask, *Conf, std::move(router))
        {
        }

        ~TOpsCompact()
        {
        }

        void Describe(IOutputStream &out) const override
        {
            out
                << "Compact{" << Mask.TabletID()
                << "." << Mask.Generation()
                << "." << Mask.Step()
                << ", eph " << Conf->Epoch
                << "}";
        }

    private:
        void Registered(TActorSystem *sys, const TActorId&) override
        {
            Logger = new NUtil::TLogger(sys, NKikimrServices::OPS_COMPACT);
        }

        TInitialState Prepare(IDriver *driver, TIntrusiveConstPtr<TScheme> scheme) override
        {
            TActivationContext::AsActorContext().RegisterWithSameMailbox(this);

            Spent = new TSpent(TAppData::TimeProvider.Get());
            Registry = AppData()->TypeRegistry;
            PageCache = GetWrittenPageCache();
            Scheme = std::move(scheme);
            Driver = driver;

            if (TierAware && Conf->Params->Context) {
                for (const auto& part : Conf->Params->Context->Inputs) {
                    SourceTiers.emplace(part.Label(), part.TierId);
                }
            }
            Outputs.Prepare(*Scheme);
            for (ui32 tierId : Outputs.GetUnrepresentableTierIds()) {
                if (auto logl = Logger->Log(ELnLev::Warn)) {
                    logl << NFmt::Do(*this) << " unrepresentable tier predicate bound for tier " << tierId;
                }
            }

            NTable::IScan::TConf conf;

            conf.NoErased = false; /* emit erase markers */
            conf.LargeEdge = Outputs.GetScanLargeEdge();

            return { EScan::Feed, conf };
        }

        EScan Seek(TLead &lead, ui64 seq) override
        {
            if (seq == 0) /* on first Seek() init compaction */ {
                const auto tags = Scheme->Tags();
                lead.To(tags, { }, NTable::ESeek::Lower);

                Outputs.Start(*Scheme);
                if (Conf->IsFulltextCompact) {
                    FtState = TFulltextCompact::Init(Conf.Get(), Scheme, Outputs.GetWriter(0));
                }

                return EScan::Feed;

            } else if (seq == 1) /* after the end(), stop compaction */ {
                // Flush remaining fulltext buffer before finishing
                if (FtState) {
                    FtState->FlushFulltextToken();
                }

                if (!Finished) {
                    Results = Outputs.Finish(WriteStats);
                    Y_ENSURE(WriteStats.Parts == Results.size());

                    WriteTxStatus();
                    Finished = true;
                }

                return Flush(true /* final flush, sleep or finish */);
            } else {
                Y_TABLET_ERROR("Compaction scan op should get only two Seeks()");
            }
        }

        EScan BeginKey(TArrayRef<const TCell> key) override
        {
            if (FtState) {
                FtState->BeginKey(key);
                if (auto logl = Logger->Log(ELnLev::Dbg03)) {
                    logl
                        << NFmt::Do(*this) << " ft begin key { "
                        << NFmt::TCells(key, *Scheme->Keys, Registry)
                        << "}";
                }
                Y_DEBUG_ABORT_UNLESS(!IsLocked);
                return Flush(false);
            }

            if (TierAware) {
                Y_ENSURE(!PendingKeyActive && !Outputs.HasActiveKey() && BufferedDeltas.empty() && DeltasOrder.empty(),
                    "Previous compaction key is not finished");
                PendingKey = TOwnedCellVec(key);
                PendingKeyActive = true;
                CurrentSourceTier.reset();
                FallbackSourceTier.reset();
            } else {
                Outputs.BeginKey(key, nullptr, Conf->Params->TierId);
            }

            if (auto logl = Logger->Log(ELnLev::Dbg03)) {
                logl
                    << NFmt::Do(*this) << " begin key { "
                    << NFmt::TCells(key, *Scheme->Keys, Registry)
                    << "}";
            }

            Y_DEBUG_ABORT_UNLESS(!IsLocked);
            return Flush(false /* intermediate, sleep or feed */);
        }

        void SetSource(const NTable::TVersionScanSource& source) override
        {
            if (!TierAware) {
                return;
            }
            Y_ENSURE(PendingKeyActive, "Compaction source outside a key");
            ui32 tier = Conf->Params->TierId;
            if (Conf->Params->Context) {
                Y_ENSURE(std::visit([](const auto* pointer) { return pointer != nullptr; }, source),
                    "Unknown compaction row source");
                if (const auto* part = std::get_if<const NTable::TPart*>(&source)) {
                    const auto it = SourceTiers.find((*part)->Label);
                    Y_ENSURE(it != SourceTiers.end(), "Compaction row source is outside the prepared inputs");
                    tier = it->second;
                } else {
                    tier = 0;
                }
            }
            CurrentSourceTier = tier;
            if (!FallbackSourceTier) {
                FallbackSourceTier = tier;
            }
        }

        EScan BeginDeltas() override
        {
            if (auto logl = Logger->Log(ELnLev::Dbg03)) {
                logl << NFmt::Do(*this) << " begin deltas";
            }

            return Flush(false /* intermediate, sleep or feed */);
        }

        EScan Feed(const TRow &row, ui64 txId) override
        {
            if (auto logl = Logger->Log(ELnLev::Dbg03)) {
                logl << NFmt::Do(*this) << " feed row { ";

                if (row.GetRowState() == NTable::ERowOp::Erase) {
                    logl << "erased";
                } else {
                    logl << NFmt::TCells(*row, *Scheme->RowCellDefaults, Registry);
                }

                logl << " txId " << txId << " }";
            }

            if (TierAware) {
                Y_ENSURE(!Outputs.HasActiveKey(), "Uncommitted delta after a committed compaction row");
                auto [it, inserted] = BufferedDeltas.try_emplace(txId);
                if (inserted) {
                    it->second = MakeHolder<TBufferedRow>(row);
                    DeltasOrder.emplace_back(txId);
                } else if (!it->second->Row.IsFinalized()) {
                    TRow merged = it->second->Row;
                    merged.Merge(row);
                    it->second = MakeHolder<TBufferedRow>(merged);
                }
                return Flush(false);
            }

            // Note: we assume the number of uncommitted transactions is limited
            auto res = Deltas.try_emplace(txId, row);
            if (res.second) {
                DeltasOrder.emplace_back(txId);
            } else if (!res.first->second.IsFinalized()) {
                res.first->second.Merge(row);
            }

            return Flush(false /* intermediate, sleep or feed */);
        }

        EScan Feed(ELockMode mode, ui64 txId) override
        {
            if (FtState) {
                // Buffer lock for later replay
                if (!IsLocked) {
                    FtState->SetLock(mode, txId);
                    IsLocked = true;
                }
                return Flush(false);
            }

            // We write the first (latest) lock we observe
            if (!IsLocked) {
                if (Outputs.HasActiveKey()) {
                    Outputs.AddKeyLock(mode, txId);
                } else {
                    PendingLockMode = mode;
                    PendingLockTxId = txId;
                }
                IsLocked = true;
            }

            return Flush(false /* intermediate, sleep or feed */);
        }

        EScan EndDeltas() override
        {
            if (auto logl = Logger->Log(ELnLev::Dbg03)) {
                logl << NFmt::Do(*this) << " end deltas";
            }

            if (FtState) {
                // Save accumulated deltas to the key buffer
                FtState->SaveDeltas(Deltas, DeltasOrder);
                return Flush(false);
            }

            // Regular writes the merged deltas at the end of this scan phase.
            // TAC keeps its owned deltas until the destination is known.
            if (!TierAware && !Deltas.empty()) {
                for (ui64 txId : DeltasOrder) {
                    const auto it = Deltas.find(txId);
                    Y_ENSURE(it != Deltas.end(), "Missing compaction delta for txId " << txId);
                    Outputs.AddKeyDelta(it->second, txId);
                }
                Deltas.clear();
                DeltasOrder.clear();
            }
            return Flush(false /* intermediate, sleep or feed */);
        }

        EScan Feed(const TRow &row, TRowVersion &rowVersion) override
        {
            if (Conf->RemovedRowVersions) {
                // Adjust rowVersion so removed versions become compacted
                rowVersion = Conf->RemovedRowVersions.AdjustDown(rowVersion);
            }

            if (auto logl = Logger->Log(ELnLev::Dbg03)) {
                logl << NFmt::Do(*this) << " feed row { ";

                if (row.GetRowState() == NTable::ERowOp::Erase) {
                    logl << "erased";
                } else {
                    logl << NFmt::TCells(*row, *Scheme->RowCellDefaults, Registry);
                }

                logl << " at " << rowVersion << " }";
            }

            if (FtState) {
                FtState->SaveVersion(row, rowVersion);
                return Flush(false);
            }

            if (TierAware && !Outputs.HasActiveKey()) {
                SelectWriter(&row, CurrentSourceTier);
            }
            Outputs.AddKeyVersion(row, rowVersion);

            return Flush(false /* intermediate, sleep or feed */);
        }

        EScan EndKey() override
        {
            if (FtState) {
                FtState->EndKey();
                IsLocked = false;

                if (auto logl = Logger->Log(ELnLev::Dbg03)) {
                    logl << NFmt::Do(*this) << " ft end key { buffered for token }";
                }
                return Flush(false);
            }

            ui32 written = 0;
            if (TierAware) {
                if (!Outputs.HasActiveKey() && (PendingLockMode != ELockMode::None || !BufferedDeltas.empty())) {
                    SelectWriter(nullptr, FallbackSourceTier);
                }
                if (Outputs.HasActiveKey()) {
                    written = Outputs.EndKey();
                }
                PendingKey = TOwnedCellVec();
                PendingKeyActive = false;
            } else {
                written = Outputs.EndKey();
            }

            if (auto logl = Logger->Log(ELnLev::Dbg03)) {
                logl << NFmt::Do(*this) << " end key { written " << written << " row versions }";
            }

            IsLocked = false;

            return Flush(false /* intermediate, sleep or feed */);
        }

        void SelectWriter(const TRow* row, std::optional<ui32> sourceTier)
        {
            Y_ENSURE(PendingKeyActive && !Outputs.HasActiveKey(), "Unexpected compaction writer selection");
            Y_ENSURE(sourceTier || !Conf->Params->Context, "Missing compaction source placement");
            Outputs.BeginKey({PendingKey.data(), PendingKey.size()}, row,
                sourceTier.value_or(Conf->Params->TierId));
            if (PendingLockMode != ELockMode::None) {
                Outputs.AddKeyLock(PendingLockMode, PendingLockTxId);
                PendingLockMode = ELockMode::None;
            }
            for (ui64 txId : DeltasOrder) {
                const auto it = BufferedDeltas.find(txId);
                Y_ENSURE(it != BufferedDeltas.end(), "Missing buffered compaction delta");
                Outputs.AddKeyDelta(it->second->Row, txId);
            }
            BufferedDeltas.clear();
            DeltasOrder.clear();
        }

        void WriteTxStatus()
        {
            if (!Conf->Frozen && !Conf->TxStatus) {
                // Nothing to compact
                return;
            }

            absl::flat_hash_map<ui64, std::optional<TRowVersion>> status;
            auto mergeStatus = [&](ui64 txId, const std::optional<TRowVersion>& version) {
                if (Conf->GarbageTransactions.Contains(txId)) {
                    // We don't write garbage transactions
                    return;
                }
                auto it = status.find(txId);
                if (it == status.end()) {
                    status[txId] = version;
                } else if (version) {
                    if (!it->second) {
                        // commit wins over remove
                        it->second = version;
                    } else if (*version < *it->second) {
                        // lowest commit version wins
                        it->second = version;
                    }
                }
            };

            for (const auto& memTable : Conf->Frozen) {
                for (const auto& pr : memTable->GetCommittedTransactions()) {
                    mergeStatus(pr.first, pr.second);
                }
                for (const ui64 txId : memTable->GetRemovedTransactions()) {
                    mergeStatus(txId, std::nullopt);
                }
            }
            for (const auto& txStatus : Conf->TxStatus) {
                for (const auto& item : txStatus->TxStatusPage->GetCommittedItems()) {
                    mergeStatus(item.GetTxId(), item.GetRowVersion());
                }
                for (const auto& item : txStatus->TxStatusPage->GetRemovedItems()) {
                    mergeStatus(item.GetTxId(), std::nullopt);
                }
            }

            if (status.empty()) {
                // Nothing to write
                return;
            }

            NTable::NPage::TTxStatusBuilder builder;
            for (const auto& pr : status) {
                if (pr.second) {
                    builder.AddCommitted(pr.first, *pr.second);
                } else {
                    builder.AddRemoved(pr.first);
                }
            }

            auto data = builder.Finish();
            if (!data) {
                // Don't write an empty page
                return;
            }

            auto dataId = Outputs.WriteExtra(data);

            if (auto logl = Logger->Log(ELnLev::Dbg03)) {
                logl << NFmt::Do(*this) << " written tx status " << dataId.Lead << " size=" << dataId.Bytes;
            }

            TxStatus.emplace_back(new NTable::TTxStatusPartStore(dataId, Conf->Epoch, data));
        }

        TAutoPtr<IDestructable> Finish(EStatus status) override
        {
            const auto fail = Failed || !Finished || status != EStatus::Done;

            auto *prod = new TProdCompact(!fail, Mask.Step(), std::move(Conf->Params),
                    std::move(YellowMoveChannels), std::move(YellowStopChannels));
            if (status == EStatus::Exception) {
                prod->Exception = std::current_exception();
            }

            if (fail) {
                Results.clear(); /* shouldn't sent w/o fixation in bs */
            }

            for (auto &result : Results) {
                Y_ENSURE(result.PageCollections, "Compaction produced a part without page collections");
                auto environment = PageCache.AddWrittenPages(result.PageCollections, [this](THolder<IEventBase> event) {
                    Send(MakeSharedPageCacheId(), event.Release());
                });

                TVector<NTable::TPageCollectionComponents> comps(result.PageCollections.size());
                NTable::TPartComponents parts{
                    .PageCollectionComponents = std::move(comps),
                    .Opaque = std::move(result.Overlay),
                    .Epoch = NTable::TEpoch::Max(),
                };

                NTable::TLoader loader(std::move(environment), std::move(parts));

                // do not preload index as it may be already offloaded
                auto fetch = loader.Run({.PreloadIndex = false, .PreloadData = false, .PreferBTreeIndex = true});

                if (Y_UNLIKELY(fetch)) {
                    TStringBuilder error;
                    error << "Just compacted part needs to load page collection " << fetch.PageCollection->Label() << " pages";
                    for (auto page : fetch.Pages) {
                        error << " " << page;
                    }
                    Y_TABLET_ERROR(error);
                }

                auto& res = prod->Results.emplace_back();
                res.Part = loader.Result();
                res.Growth = std::move(result.Growth);
                res.OutputId = result.OutputId;
                Y_ENSURE(res.Part, "Unexpected result without a part after compaction");
            }

            prod->TxStatus = std::move(TxStatus);

            if (auto logl = Logger->Log(fail ? ELnLev::Error : ELnLev::Info)) {
                auto raito = WriteStats.Bytes ? (WriteStats.Coded + 0.) / WriteStats.Bytes : 0.;

                logl
                    << NFmt::Do(*this) << " end=" << status
                    << ", " << Blobs << " blobs " << WriteStats.Rows << "r"
                    << " (max " << Conf->Outputs.front().Layout.MaxRows << ")"
                    << ", put " << NFmt::If(Spent.Get());

                for (const auto &result : prod->Results) {
                    if (auto *part = result.Part.As<NTable::TPartStore>()) {
                        auto lobs = part->Blobs ? part->Blobs->Total() : 0;
                        auto small = part->Small ? part->Small->Stats().Size : 0;
                        auto large = part->Large ? part->Large->Stats().Size : 0;
                        auto grow = NTable::TScreen::Sum(result.Growth);

                        logl
                            << " Part{ " << part->GetPageCollectionCount() << " pk"
                            << ", lobs " << (lobs - grow) << " +" << grow
                            << ", (" << part->DataSize()
                                << " " << small << " " << large <<")b"
                            << " }";
                    }
                }

                if (prod->Results) {
                    logl << ", ecr=" << Sprintf("%.3f", raito);
                }

                for (const auto &txStatus : prod->TxStatus) {
                    logl << " TxStatus{ " << txStatus->Label << " }";
                }
            }

            if (fail) {
                Y_ENSURE(!prod->Results); /* shouldn't sent w/o fixation in bs */
            } else if (bool(prod->Results) != bool(WriteStats.Rows > 0)) {
                Y_TABLET_ERROR("Unexpected rows production result after compaction");
            } else if ((bool(prod->Results) || bool(prod->TxStatus)) != bool(Blobs > 0)) {
                Y_TABLET_ERROR("Unexpected blobs production result after compaction");
            }

            Driver = nullptr;

            PassAway();

            return prod;
        }

        bool OnUnhandledException(const std::exception& exc) override
        {
            if (!Driver) {
                return false;
            }
            Driver->Throw(exc);
            return true;
        }

        EScan Flush(bool last)
        {
            // Only completed blobs count towards Flushing. Unfinished pages in
            // any output must not put the scan to sleep without in-flight I/O.
            for (NPageCollection::TGlob& one : Outputs.GetBlobsToSave()) {
                FlushToBs(std::move(one));
            }

            EScan scan = EScan::Sleep;

            if (last) {
                scan = (Flushing > 0 ? EScan::Sleep : EScan::Final);
            } else {
                scan = (Flushing >= MaxFlight ? EScan::Sleep : EScan::Feed);
            }
            Y_DEBUG_ABORT_UNLESS(scan != EScan::Sleep || Failed || Writing > 0,
                "Compaction stopped for writes without an in-flight request");

            Spent->Alter(scan != EScan::Sleep);

            return scan;
        }

        void Inbox(TEventHandlePtr &eh)
        {
            if (auto *ev = eh->CastAsLocal<TEvPutResult>()) {
                Handle(*ev);
            } else if (eh->CastAsLocal<TEvents::TEvUndelivered>()) {
                if (auto logl = Logger->Log(ELnLev::Error)) {
                    logl
                        << NFmt::Do(*this) << " cannot send put event to BS";
                }

                if (!std::exchange(Failed, true))
                    Driver->Touch(EScan::Final);
            } else {
                Y_TABLET_ERROR("Compaction actor got an unexpected event");
            }
        }

        void Handle(TEvPutResult &msg)
        {
            if (!NPageCollection::TGroupBlobsByCookie::IsInPlane(msg.Id, Mask)) {
                Y_TABLET_ERROR("TEvPutResult Id mask is differ from used");
            } else if (Writing < msg.Id.BlobSize()) {
                Y_TABLET_ERROR("Compaction writing bytes counter is out of sync");
            } else if (Flushing < msg.Id.BlobSize()) {
                Y_TABLET_ERROR("Compaction flushing bytes counter is out of sync");
            }

            Writing -= msg.Id.BlobSize();
            Flushing -= msg.Id.BlobSize();

            const ui32 channel = msg.Id.Channel();

            if (msg.StatusFlags.Check(NKikimrBlobStorage::StatusDiskSpaceLightYellowMove)) {
                Y_DEBUG_ABORT_UNLESS(channel < 256);
                if (!SeenYellowMoveChannels[channel]) {
                    SeenYellowMoveChannels[channel] = true;
                    YellowMoveChannels.push_back(channel);
                }
            }
            if (msg.StatusFlags.Check(NKikimrBlobStorage::StatusDiskSpaceYellowStop)) {
                Y_DEBUG_ABORT_UNLESS(channel < 256);
                if (!SeenYellowStopChannels[channel]) {
                    SeenYellowStopChannels[channel] = true;
                    YellowStopChannels.push_back(channel);
                }
            }

            Outputs.UpdateChannelsShares(channel, msg.ApproximateFreeSpaceShare);

            const auto ok = (msg.Status == NKikimrProto::OK);

            if (auto logl = Logger->Log(ok ? ELnLev::Debug: ELnLev::Error)) {
                logl
                    << NFmt::Do(*this)
                    << " put " << msg.Id.ToString()
                    << " result " << msg.Status
                    << " flags " << msg.StatusFlags
                    << " left " << Flushing << "b";
            }

            if (ok) {
                Send(Owner, new NBlockIO::TEvStat(NBlockIO::EDir::Write, NBlockIO::EPriority::Bulk, msg.GroupId, msg.Id));

                while (!WriteQueue.empty() && Writing < MaxFlight) {
                    SendToBs(std::move(WriteQueue.front()));
                    WriteQueue.pop_front();
                }

                Y_DEBUG_ABORT_UNLESS(Flushing == 0 || Writing > 0, "Unexpected: Flushing > 0 and Writing == 0");

                if (Flushing == 0) {
                    Spent->Alter(true /* resource available again */);
                    Driver->Touch(Finished ? EScan::Final : EScan::Feed);
                }
            } else if (!std::exchange(Failed, true)) {
                Driver->Touch(EScan::Final);
            }
        }

        void FlushToBs(NPageCollection::TGlob&& glob)
        {
            Y_ENSURE(glob.GId.Logo.BlobSize() == glob.Data.size(),
                "Written LogoBlob size doesn't match id");

            Flushing += glob.GId.Logo.BlobSize();
            Blobs++;

            if (Writing < MaxFlight && WriteQueue.empty()) {
                SendToBs(std::move(glob));
            } else {
                Y_DEBUG_ABORT_UNLESS(Failed || Writing > 0, "Unexpected: enqueued blob when Writing == 0");
                WriteQueue.emplace_back(std::move(glob));
            }
        }

        void SendToBs(NPageCollection::TGlob&& glob)
        {
            auto id = glob.GId;

            Writing += id.Logo.BlobSize();
            Y_DEBUG_ABORT_UNLESS(Writing <= Flushing, "Unexpected: Writing > Flushing");

            if (auto logl = Logger->Log(ELnLev::Debug)) {
                logl
                    << NFmt::Do(*this)
                    << " saving " << id.Logo.ToString()
                    << " left " << Flushing << "b";
            }

            auto flag = NKikimrBlobStorage::AsyncBlob;
            auto *ev = new TEvPut(TEvPut::TParameters{
                .BlobId = id.Logo,
                .Buffer = TRope(std::exchange(glob.Data, TString{ })),
                .Deadline = TInstant::Max(),
                .HandleClass = flag,
                .Tactic = TEvBlobStorage::TEvPut::ETactic::TacticMaxThroughput,
                .WriteSource = TWriteSource::FlatCompactionPut,
                .DataKind = Conf->DataKind,
                .ExternalRelevanceWatcher = RelevanceTracker,
            });
            auto ctx = ActorContext();

            SendToBSProxy(ctx, id.Group, ev);
        }

    private:
        const TLogoBlobID Mask;
        const TActorId Owner;
        TMessageRelevanceOwner RelevanceTracker = std::make_shared<TMessageRelevanceTracker>();
        TAutoPtr<NUtil::ILogger> Logger;
        IDriver * Driver = nullptr;
        THolder<TCompactCfg> Conf;
        const bool TierAware;
        TIntrusiveConstPtr<TScheme> Scheme;

        TCompactionOutputs Outputs;

        NTable::TWriteStats WriteStats;
        TVector<TCompactionOutputs::TResult> Results;
        TVector<TIntrusiveConstPtr<NTable::TTxStatusPart>> TxStatus;
        const NScheme::TTypeRegistry * Registry = nullptr;
        TWrittenPageCache PageCache;

        bool Finished = false;
        bool Failed = false;/* Failed to write blobs    */
        TAutoPtr<TSpent> Spent; /* Blockage on write stats  */
        ui64 Blobs = 0;     /* Blobs produced by writer */
        ui64 Writing = 0;   /* Bytes flying to storage  */
        ui64 Flushing = 0;  /* Bytes flushing to storage */

        std::bitset<256> SeenYellowMoveChannels;
        std::bitset<256> SeenYellowStopChannels;
        TVector<ui32> YellowMoveChannels;
        TVector<ui32> YellowStopChannels;
        TDeque<NPageCollection::TGlob> WriteQueue;

        // The scan may release source pages before routing the first committed
        // row. Each pending delta owns its cells, preserving cell operations
        // (including Empty/Reset/Null and external references).
        struct TBufferedRow {
            explicit TBufferedRow(const TRow& row)
                : Row(row.Size())
                , Cells(row.Size())
            {
                Row.Touch(row.GetRowState());
                if (row.GetRowState() == NTable::ERowOp::Erase) {
                    return;
                }
                for (ui32 pos = 0; pos < row.Size(); ++pos) {
                    const auto op = row.GetCellOp(pos);
                    if (op == NTable::ECellOp::Empty) {
                        continue;
                    }
                    const auto& cell = row.Get(pos);
                    TCell saved;
                    if (!cell.IsNull()) {
                        Cells[pos].assign(cell.Data(), cell.Size());
                        saved = TCell(Cells[pos].data(), Cells[pos].size());
                    }
                    Row.Set(pos, op, saved);
                }
            }

            TRow Row;
            TVector<TString> Cells;
        };

        THashMap<TLogoBlobID, ui32> SourceTiers;
        TOwnedCellVec PendingKey;
        bool PendingKeyActive = false;
        std::optional<ui32> CurrentSourceTier;
        std::optional<ui32> FallbackSourceTier;
        ELockMode PendingLockMode = ELockMode::None;
        ui64 PendingLockTxId = 0;
        THashMap<ui64, THolder<TBufferedRow>> BufferedDeltas;

        THashMap<ui64, TRow> Deltas;
        TSmallVec<ui64> DeltasOrder;
        bool IsLocked = false;

        std::unique_ptr<TFulltextCompact> FtState;
    };
}
}
