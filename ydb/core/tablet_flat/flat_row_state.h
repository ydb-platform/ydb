#pragma once

#include <ydb/core/tablet_flat/base/flat_row_eggs.h>
#include "util_fmt_abort.h"
#include <ydb/core/base/logoblob.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <util/generic/vector.h>

namespace NKikimr {
namespace NTable {

    struct TBlobSource {
        TLogoBlobID Id;
        EBlobRelocation Relocation = EBlobRelocation::None;
    };

    class TRowState {
    public:
        enum class EBlobPayloads : ui8 {
            Load,
            Skip, // Cell operations are available, blob payloads are not.
        };

        TRowState(size_t slots = 0, EBlobPayloads blobPayloads = EBlobPayloads::Load)
            : BlobPayloads(blobPayloads)
        {
            Init(slots);
        }

        void Init(size_t slots)
        {
            ResetState(slots);
            Cells.assign(slots, { });
        }

        void Reset(TArrayRef<const TCell> cellDefaults)
        {
            ResetState(cellDefaults.size());
            Cells.assign(cellDefaults.begin(), cellDefaults.end());
        }

        ui32 Need() const noexcept { return Need_; }
        ui32 Left() const noexcept { return Left_; }
        TPos Size() const noexcept { return State.size(); }
        void SkipBlobPayloads() noexcept { BlobPayloads = EBlobPayloads::Skip; }
        bool LoadBlobPayloads() const noexcept { return BlobPayloads == EBlobPayloads::Load; }

        bool operator==(ERowOp rop) const noexcept
        {
            return Rop == rop;
        }

        bool operator!=(ERowOp rop) const noexcept
        {
            return Rop != rop;
        }

        ERowOp GetRowState() const {
            return Rop;
        }

        bool Touch(ERowOp op)
        {
            Y_ENSURE(!(Rop == ERowOp::Erase || Rop == ERowOp::Reset),
                "Sequence for row state is already finalized");

            switch (op) {
                case ERowOp::Upsert:
                case ERowOp::Reset:
                    Rop = op;
                    return Left_ > 0; /* process current row when needed */
                case ERowOp::Erase:
                    Rop = (Rop == ERowOp::Absent ? ERowOp::Erase : ERowOp::Reset);
                    return false; /* current row shouldn't be processed */
                default:
                    Y_TABLET_ERROR("Unexpected row rolling operation code: " << ui8(op));
            }
        }

        void SetOp(TPos on, TCellOp code)
        {
            Y_ENSURE(State[on] == ECellOp::Empty, "Updating cell that already has a value assigned");

            if (Y_UNLIKELY(code == ECellOp::Empty)) {
                // Source column is not set, nothing to update
                // N.B. doesn't really happen in practice
                return;
            }

            Y_ENSURE(Left_ > 0, "Cells update counter is out of sync");
            --Left_;

            // Non-inline nulls stand for a missing group page or blob.
            Need_ += bool(code == ECellOp::Null && code != ELargeObj::Inline);
            State[on] = code == ECellOp::Null && code == ELargeObj::Inline ? TCellOp(ECellOp::Set) : code;
        }

        void Set(TPos on, TCellOp code, const TCell &cell)
        {
            SetOp(on, code);
            if (code != ECellOp::Empty && code != ECellOp::Reset) {
                Cells[on] = code == ECellOp::Null && code == ELargeObj::Inline ? TCell{} : cell;
            }
        }

        void Merge(const TRowState& other) {
            Y_ENSURE(!(Rop == ERowOp::Erase || Rop == ERowOp::Reset),
                "Sequence for row state is already finalized");

            if (Y_UNLIKELY(other.Rop == ERowOp::Absent)) {
                return;
            }

            if (Touch(other.Rop)) {
                Y_DEBUG_ABORT_UNLESS(State.size() == other.State.size());
                for (TPos i = 0; i < other.State.size(); ++i) {
                    if (State[i] != ECellOp::Empty || other.State[i] == ECellOp::Empty) {
                        continue;
                    }
                    Set(i, other.State[i], other.Cells[i]);
                    if (const auto* source = other.GetBlobSource(i)) {
                        SetBlobSource(i, *source);
                    }
                }
            }
        }

        TArrayRef<const TCell> operator*() const noexcept
        {
            return Cells;
        }

        const TCell& Get(TPos pos) const noexcept
        {
            return Cells[pos];
        }

        TCellOp GetCellOp(TPos pos) const noexcept
        {
            return State[pos];
        }

        void SetBlobSource(TPos pos, const TBlobSource& source)
        {
            if (BlobSources.empty()) {
                BlobSources.resize(Cells.size());
            }
            BlobSources[pos] = source;
        }

        const TBlobSource* GetBlobSource(TPos pos) const noexcept
        {
            return !BlobSources.empty() && BlobSources[pos].Id ? &BlobSources[pos] : nullptr;
        }

        bool IsFinalized() const noexcept
        {
            return (Rop == ERowOp::Upsert && Left_ == 0)
                    || Rop == ERowOp::Erase
                    || Rop == ERowOp::Reset;
        }

        bool IsFinalized(TPos pos) const noexcept
        {
            if (pos < State.size()) {
                return GetCellOp(pos) != ECellOp::Empty;
            } else {
                return false;
            }
        }

    private:
        friend struct TSavedRow;
        friend class TTable;

        // A precharge only needs to know which columns have been resolved.
        void ResetState(size_t slots)
        {
            Rop = ERowOp::Absent;
            Need_ = 0;
            Left_ = slots;
            State.assign(slots, { });
            BlobSources.clear();
        }

        ERowOp Rop = ERowOp::Absent;
        EBlobPayloads BlobPayloads;
        ui32 Need_ = 0;     /* Dangled cells state      */
        ui32 Left_ = 0;     /* Cells with unknown state */
        TStackVec<TCellOp, 64> State;
        TSmallVec<TCell> Cells;
        // Populated only when a scan materializes external blobs for relocation.
        TVector<TBlobSource> BlobSources;
    };

}
}
