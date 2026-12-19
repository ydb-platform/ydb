#pragma once

#include "flat_abi_evol.h"
#include "flat_redo_layout.h"
#include "flat_update_op.h"
#include "flat_util_binary.h"
#include "flat_sausage_solid.h"
#include "util_basics.h"
#include "util_fmt_abort.h"

#include <util/stream/buffer.h>
#include <util/system/sanitizers.h>
#include <util/generic/list.h>

#include <cstring>

namespace NKikimr {
namespace NTable {
namespace NRedo {

    struct IAnnex {
        struct TLimit {
            ui32 MinExternSize;
            ui32 MaxExternSize;

            bool IsExtern(ui32 size) const noexcept {
                return size >= MinExternSize && size <= MaxExternSize;
            }
        };

        struct TResult {
            TResult() = default;

            TResult(ui32 ref) : Ref(ref) { }

            explicit operator bool() const noexcept
            {
                return Ref != Max<ui32>();
            }

            ui32 Ref = Max<ui32>();
        };

        virtual ~IAnnex() = default;

        /* Limit(...) is the temporary hack required for calculation exact
            space occupied by event in redo log buffer. It will work with
            single family tables but it is not scaled to multiple families.
         */

        virtual TLimit Limit(ui32 table) = 0;
        virtual TResult Place(ui32 table, TTag, TArrayRef<const char>) = 0;
    };

    class TWriter {
    private:
        struct TOutputMark {
        };

    public:
        using TOpsRef = TArrayRef<const TUpdateOp>;
        using IOut = TOutputMark;

        enum class EMode {
            Plain,
            TransactionBody,
        };

        TWriter() = default;

        // A writer's logical size and slot state belong to its storage.
        // Transfer the serialized bytes with Join/Finish, not the writer itself.
        TWriter(const TWriter&) = delete;
        TWriter& operator=(const TWriter&) = delete;
        TWriter(TWriter&&) = delete;
        TWriter& operator=(TWriter&&) = delete;

        explicit TWriter(EMode mode)
            : PrepareBeginSlot_(mode == EMode::TransactionBody)
        { }

        explicit operator bool() const noexcept
        {
            return bool(Events);
        }

        size_t Bytes() const noexcept
        {
            return TotalSize;
        }

        // The least ABI evolution required to read written events, 0 when any reader can
        ui32 RequiredEvolution() const noexcept
        {
            return RequiredEvolution_;
        }

        TWriter& EvBegin(ui32 tail, ui32 head, ui64 serial, ui64 stamp)
        {
            Y_ENSURE(tail <= head, "Invalid ABI/API evolution span");
            Y_ENSURE(serial > 0, "Serial of EvBegin starts with 1");

            const ui32 size = sizeof(TEvBegin_v1);

            TEvBegin_v1 ev{ { ERedo::Begin, 0, 0x8000, size },
                                tail, head, serial, stamp };

            auto out = Begin(size);

            Write(out, &ev, sizeof(ev));

            return Flush(size);
        }

        TWriter& EvFlush(ui32 table, ui64 stamp, TEpoch epoch)
        {
            const ui32 size = sizeof(TEvFlush);

            TEvFlush ev{ { ERedo::Flush, 0, 0x8000, size },
                                table, 0, stamp, epoch.ToRedoLog() };

            auto out = Begin(size);

            Write(out, &ev, sizeof(ev));

            return Flush(size);
        }

        TWriter& EvAnnex(TArrayRef<const NPageCollection::TGlobId> blobs)
        {
            using namespace  NUtil::NBin;

            Y_ENSURE(blobs.size() <= Max<ui32>(), "Too large blobs catalog");

            const ui32 size = sizeof(TEvAnnex) + SizeOf(blobs);

            TEvAnnex ev{ { ERedo::Annex, 0, 0x8000, size }, ui32(blobs.size()) };

            auto out = Begin(size);

            Write(out, &ev, sizeof(ev));
            Write(out, static_cast<const void*>(blobs.begin()), SizeOf(blobs));

            return Flush(size);
        }

        template<class TCallback>
        TWriter& EvUpdate(ui32 table, ERowOp rop, TRawVals key, TOpsRef ops, ERedo tag, ui32 tailSize, TCallback&& tailCallback)
        {
            if (TCellOp::HaveNoOps(rop) && ops) {
                Y_TABLET_ERROR("Given ERowOp cannot have update operations");
            } else if (key.size() + ops.size() > Max<ui16>()) {
                Y_TABLET_ERROR("Too large key or too many operations in one ops");
            }

            const ui32 size = sizeof(TEvUpdate) + tailSize + CalcSize(key, ops);
            auto out = Begin(size);

            TEvUpdate ev{ { tag, 0, 0x8000, size },
                                table, rop, 0, ui16(key.size()), ui16(ops.size()) };

            Write(out, &ev, sizeof(ev));

            tailCallback(out);

            Write(out, key);
            Write(out, ops);

            return Flush(size);
        }

        TWriter& EvUpdate(ui32 table, ERowOp rop, TRawVals key, TOpsRef ops, TRowVersion rowVersion)
        {
            if (rowVersion > TRowVersion::Min()) {
                return EvUpdate(table, rop, key, ops, ERedo::UpdateV, sizeof(TEvUpdateV), [&](auto& out) {
                    TEvUpdateV tail{ rowVersion.Step, rowVersion.TxId };
                    Write(out, &tail, sizeof(tail));
                });
            } else {
                return EvUpdate(table, rop, key, ops, ERedo::Update, 0, [](auto&){
                    // nothing
                });
            }
        }

        TWriter& EvUpdateTx(ui32 table, ERowOp rop, TRawVals key, TOpsRef ops, ui64 txId, ui32 savepointSeqNum = 0)
        {
            if (savepointSeqNum) {
                // Older versions cannot read this event, so its redo chunk is labeled with a newer
                // evolution and they fail with an explicit ABI error. After it is written a tablet
                // cannot be downgraded to a version without savepoint support until all data with
                // savepoint seq nums is compacted away. It is only written when savepoints are used.
                RequiredEvolution_ = Max(RequiredEvolution_, SavepointSeqNumEvolution);
                return EvUpdate(table, rop, key, ops, ERedo::UpdateTxSavepointSeqNum, sizeof(TEvUpdateTxSavepointSeqNum),
                    [&](auto& out) {
                        TEvUpdateTxSavepointSeqNum tail{ txId, savepointSeqNum };
                        Write(out, &tail, sizeof(tail));
                    });
            }

            return EvUpdate(table, rop, key, ops, ERedo::UpdateTx, sizeof(TEvUpdateTx),
                [&](auto& out) {
                    TEvUpdateTx tail{ txId };
                    Write(out, &tail, sizeof(tail));
                });
        }

        TWriter& EvRemoveTx(ui32 table, ui64 txId)
        {
            const ui32 size = sizeof(TEvRemoveTx);

            TEvRemoveTx ev{ { ERedo::RemoveTx, 0, 0x8000, size },
                            table, 0, txId };

            auto out = Begin(size);

            Write(out, &ev, sizeof(ev));

            return Flush(size);
        }

        TWriter& EvCommitTx(ui32 table, ui64 txId, TRowVersion rowVersion)
        {
            const ui32 size = sizeof(TEvCommitTx);

            TEvCommitTx ev{ { ERedo::CommitTx, 0, 0x8000, size },
                            table, 0, txId, rowVersion.Step, rowVersion.TxId };

            auto out = Begin(size);

            Write(out, &ev, sizeof(ev));

            return Flush(size);
        }

        TWriter& EvLockRowTx(ui32 table, ELockMode mode, TRawVals key, ui64 txId)
        {
            if (key.size() > Max<ui16>()) {
                Y_TABLET_ERROR("Key too large");
            }

            const ui32 size = sizeof(TEvLockRowTx) + CalcSize(key);
            auto out = Begin(size);

            TEvLockRowTx ev{
                .Label = { ERedo::LockRowTx, 0, 0x8000, size },
                .Table = table,
                .Mode = mode,
                .Pad0_ = 0,
                .Keys = ui16(key.size()),
                .TxId = txId };

            Write(out, &ev, sizeof(ev));
            Write(out, key);

            return Flush(size);
        }

        TWriter& Join(TWriter &&log)
        {
            const size_t prefixSize = TotalSize;
            const size_t bodySize = log.TotalSize;
            RequiredEvolution_ = Max(RequiredEvolution_, std::exchange(log.RequiredEvolution_, 0));
            TotalSize += std::exchange(log.TotalSize, 0);
            if (log.HasBeginSlot_) {
                // Only a single, already finalized Begin event fits the slot.
                // Other prefixes keep the normal concatenation order.
                if (!HasBeginSlot_ && prefixSize == BeginSlotSize && IsBeginPrefix()) {
                    std::memcpy(log.Events.Detach(), std::as_const(Events).data(), BeginSlotSize);
                    Events.swap(log.Events);
                } else {
                    Events.append(std::as_const(log.Events).data() + BeginSlotSize, bodySize);
                }
                log.HasBeginSlot_ = false;
            } else {
                Events.append(log.Events);
            }
            log.Events.clear();

            return *this;
        }

        TString Finish() &&
        {
            // A transactional body finished without a prefix still exposes
            // its logical bytes only. The normal commit path consumes the slot in Join.
            if (HasBeginSlot_) {
                Events.erase(0, BeginSlotSize);
                HasBeginSlot_ = false;
            }
            TString events;
            events.swap(Events);

            NSan::CheckMemIsInitialized(events.data(), events.size());

            TotalSize = 0;
            RequiredEvolution_ = 0;
            return events;
        }

    private:
        static constexpr size_t BeginSlotSize = sizeof(TEvBegin_v1);
        // Small transactions use the original allocation path. For a large
        // transactional body, provision the slot only at a required growth.
        static constexpr size_t MinSlotBodySize = 1 << 20;

        bool IsBeginPrefix() const noexcept {
            if (Events.size() != BeginSlotSize) {
                return false;
            }
            TChunk label;
            std::memcpy(&label, Events.data(), sizeof(label));
            return label.Event == ERedo::Begin && label.Pad0_ == 0 &&
                label.Pad1_ == 0x8000 && label.Size == BeginSlotSize;
        }

        TOutputMark Begin(size_t bytes)
        {
            if ((Events.capacity() - Events.size()) < bytes) {
                // Round logical bytes, not the extra physical slot, to keep
                // the original growth boundaries for ordinary body events.
                const size_t required = Events.size() - (HasBeginSlot_ ? BeginSlotSize : 0) + bytes;
                const size_t capacity = FastClp2(required);
                if (HasBeginSlot_) {
                    if (capacity <= Events.max_size() - BeginSlotSize) {
                        Events.reserve(capacity + BeginSlotSize);
                    } else {
                        // The advisory slot must not reduce the logical limit.
                        Events.erase(0, BeginSlotSize);
                        HasBeginSlot_ = false;
                        Events.reserve(capacity);
                    }
                } else if (PrepareBeginSlot_ && required >= MinSlotBodySize &&
                    capacity >= required && capacity <= Events.max_size() - BeginSlotSize) {
                    // Add only the fixed slot to an already-required growth.
                    TString replacement;
                    replacement.reserve(capacity + BeginSlotSize);
                    replacement.append(BeginSlotSize, '\0');
                    replacement.append(Events);
                    Events.swap(replacement);
                    HasBeginSlot_ = true;
                } else {
                    Events.reserve(capacity);
                }
            }

            return TOutputMark{};
        }

        TWriter& Flush(size_t bytes)
        {
            TotalSize += bytes;

            Y_ENSURE(Events.size() == TotalSize + (HasBeginSlot_ ? BeginSlotSize : 0),
                "Got an inconsistent redo entry size");

            return *this;
        }

        ui32 CalcSize(TRawVals key) const noexcept
        {
            ui32 size = 0;

            for (const auto &one: key)
                size += sizeof(TValue) + one.Size();

            return size;
        }

        ui32 CalcSize(TRawVals key, TOpsRef ops) const noexcept
        {
            ui32 size = CalcSize(key);

            for (const auto &one : ops) {
                size += sizeof(TUpdate) + one.Value.Size();
            }

            return size;
        }

        void Write(IOut &out, TRawVals key)
        {
            for (const auto &one : key) {
                /* The only way of converting nulls in keys now */

                const ui16 type = one.IsEmpty() ? 0 : one.Type();

                TValue keyEl = { type, one.Size() };

                Write(out, &keyEl, sizeof(keyEl));
                Write(out, one.Data(), one.Size());
            }
        }

        void Write(IOut &out, TOpsRef ops)
        {
            for (const auto &one: ops) {
                /* Log enty cannot represent this ECellOp types with payload */

                Y_ENSURE(!(one.Value && TCellOp::HaveNoPayload(one.Op)));

                const ui16 type = one.Value.Type();

                if (one.Value.IsEmpty()) {
                    // Log entry cannot recover null value type, since we
                    // store null values using a special 0 type id.
                    Y_ENSURE(type == 0, "Cannot write typed null values");
                    // Null value cannot have ECellOp::Set as its op, since we
                    // don't have the necessary type id, instead we expect
                    // it to be either ECellOp::Null or ECellOp::Reset.
                    Y_ENSURE(one.Op != ECellOp::Set, "Cannot write ECellOp::Set with a null value");
                }

                Write(out, one.Op, one.Tag, type, one.Value.AsRef());
            }
        }

        void Write(IOut &out, TCellOp cellOp, TTag tag, ui16 type, TArrayRef<const char> raw)
        {
            TUpdate up = { cellOp, tag, { type , ui32(raw.size()) } };

            Write(out, &up, sizeof(up));
            Write(out, raw.data(), raw.size());
        }

        void Write(IOut &, const void *ptr, size_t size)
        {
            NSan::CheckMemIsInitialized(ptr, size);
            Events.append(reinterpret_cast<const char*>(ptr), size);
        }

    private:
        size_t TotalSize = 0;
        ui32 RequiredEvolution_ = 0;
        bool PrepareBeginSlot_ = false;
        bool HasBeginSlot_ = false;
        TString Events;
    };

}
}
}
