#pragma once
#include "defs.h"
#include <util/generic/hash.h>

namespace NKikimr {
namespace NTable {

    struct TPartView;

    struct TPartStats {
        ui64 PartsCount = 0;    /* Total used TPart units in db    */
        ui64 FlatIndexBytes = 0;
        ui64 BTreeIndexBytes = 0;
        ui64 OtherBytes = 0;    /* Other metadata and sys. indexes */
        ui64 ByKeyBytes = 0;
        ui64 PlainBytes = 0;    /* Plain data pages size           */
        ui64 CodedBytes = 0;    /* Encoded data pages size         */
        ui64 SmallBytes = 0;    /* Size of outer blobs in page collections  */
        ui64 SmallItems = 0;    /* Outer blobs count in page collections    */
        ui64 LargeBytes = 0;    /* Size of external blobs in parts */
        ui64 LargeItems = 0;    /* External blobs count in parts   */
        ui64 RowsErase = 0;     /* Rows with ERowOp::Erase codes     */
        ui64 RowsTotal = 0;     /* Total count of rows             */

        explicit operator bool() const {
            return PartsCount > 0;
        }

        void Add(const TPartView& partView);
        bool Remove(const TPartView& partView);

        TPartStats& operator+=(const TPartStats& rhs);
        TPartStats& operator-=(const TPartStats& rhs);
    };

    struct TIteratorStats {
        ui64 DeletedRowSkips = 0;
        ui64 InvisibleRowSkips = 0;
        // When true an observed erase may possibly change due to undecided or
        // skipped changes above. This is a special case to simplify erase
        // cache updates, i.e. when UncertainErase is true observed erases
        // cannot be cached, since it might change in a different query.
        bool UncertainErase = false;
    };

    struct TSelectStats : TIteratorStats {
        ui64 Sieved = 0;
        ui64 Weeded = 0;
        ui64 NoKey = 0;
    };

    struct TCompactionStats {
        ui64 PartCount = 0;
        ui64 MemRowCount = 0;
        ui64 MemDataSize = 0;
        ui64 MemDataWaste = 0;
    };

    // Statistics of loaded on-disk parts, including the tier's final parts.
    struct TTierStorageStats {
        ui64 DataSize = 0; // Part backing bytes, proportional for sliced parts.
        ui64 RowCount = 0; // Main rows in parts, including erase markers.

        TTierStorageStats& operator+=(const TTierStorageStats& other) {
            DataSize += other.DataSize;
            RowCount += other.RowCount;
            return *this;
        }
    };

    using TTierStats = THashMap<ui32, TTierStorageStats>;

    struct TTierKeyMovement {
        ui64 Moved = 0;
        ui64 Stayed = 0;

        TTierKeyMovement& operator+=(const TTierKeyMovement& other) noexcept {
            Moved += other.Moved;
            Stayed += other.Stayed;
            return *this;
        }
    };

    struct TTableRuntimeStats {
        ui64 OpenTxCount = 0;
        ui64 TxsWithDataCount = 0;
        ui64 CommittedTxCount = 0;
        ui64 RemovedTxCount = 0;
        ui64 RemovedCommittedTxs = 0;

        TTableRuntimeStats& operator+=(const TTableRuntimeStats& s) noexcept {
            OpenTxCount += s.OpenTxCount;
            TxsWithDataCount += s.TxsWithDataCount;
            CommittedTxCount += s.CommittedTxCount;
            RemovedTxCount += s.RemovedTxCount;
            RemovedCommittedTxs += s.RemovedCommittedTxs;
            return *this;
        }

        TTableRuntimeStats& operator-=(const TTableRuntimeStats& s) noexcept {
            OpenTxCount -= s.OpenTxCount;
            TxsWithDataCount -= s.TxsWithDataCount;
            CommittedTxCount -= s.CommittedTxCount;
            RemovedTxCount -= s.RemovedTxCount;
            RemovedCommittedTxs -= s.RemovedCommittedTxs;
            return *this;
        }
    };

}
}
