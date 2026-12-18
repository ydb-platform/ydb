#pragma once

#include <variant>

#include <ydb/core/base/defs.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <util/generic/bitmap.h>
#include "flat_page_base.h"
#include "flat_page_label.h"
#include "util_fmt_abort.h"

namespace NKikimr::NTable::NPage {
    
    /*
        TKey binary layout
        .-------------------------.
        | Non-null cell bitmap    | for all schema key columns
        .-------------------------.      -.
        | value OR offs           | col_1 |
        .-------------------------.       |
        |       .    .    .       |       | for each non-null column
        .-------------------------.       |
        | value OR offs           | col_K |
        .-.------.--.-------.-----.      -'
        | |      |  |       |     | var-size values
        '-'------'--'-------'-----'

        TKey fixed binary layout
        .-------------------------.      -.
        | value                   | col_1 |
        .-------------------------.       |
        |       .    .    .       |       | for each schema column, non-null
        .-------------------------.       |
        | value                   | col_K |
        '-------------------------'      -'

        TBtreeIndexNode page binary layout
        - TLabel - page label
        - THeader - page header
        - TPgSize[N] - keys offsets
        - TKey[N] - keys data                <-- var-size
        - TChild[N+1] - children

        TBtreeIndexNode fixed page binary layout
        - TLabel - page label
        - THeader - page header
        - TKey[N] - keys data                <-- fixed-size
        - TChild[N+1] - children
    */

    /// Universal page reference — either a V1 page ID or a V2 byte-offset location.
    struct TPageRef : std::variant<TPageId, TPageLocation> {
        using TBase = std::variant<TPageId, TPageLocation>;
        using TBase::variant;

        bool IsValid() const noexcept {
            return !(std::holds_alternative<TPageLocation>(*this) && !std::get<TPageLocation>(*this));
        }

        bool operator==(const TPageRef& other) const {
            return static_cast<const TBase&>(*this) == static_cast<const TBase&>(other);
        }
        bool operator!=(const TPageRef& other) const { return !(*this == other); }
    };

    class TBtreeIndexNode {
    public:
        using TColumns = TArrayRef<const TPartScheme::TColumn>;
        using TCells = TArrayRef<const TCell>;

#pragma pack(push,1)
        struct THeader {
            TRecIdx KeysCount;
            TPgSize KeysSize;
            ui8 IsShortChildFormat : 1;
            ui8 FixedKeySize : 7;
            
            const static ui8 MaxFixedKeySize = 127;
        } Y_PACKED;

        static_assert(sizeof(THeader) == 9, "Invalid TBtreeIndexNode THeader size");

        struct TIsNullBitmap {
            static TPos Length(TPos capacity) {
                // round up (capacity / 8)
                return (capacity + 7) >> 3;
            }

            bool IsNull(TPos pos) const {
                ui8 x = reinterpret_cast<const ui8*>(this)[pos >> 3];
                return (x >> (pos & 7)) & 1;
            }

            void SetNull(TPos pos) {
                ui8& x = reinterpret_cast<ui8*>(this)[pos >> 3];
                x |= (1 << (pos & 7));
            }

            // 1 bit = null
            ui8 IsNullBitmap_;
        } Y_PACKED;

        static_assert(sizeof(TIsNullBitmap) == 1, "Invalid TBtreeIndexNode TIsNullBitmap size");

        struct TShortChild {
            TPageId PageId_;
            TRowId RowCount_;
            ui64 DataSize_;

            auto operator<=>(const TShortChild&) const = default;

            inline TPageId GetPageId() const noexcept {
                return PageId_;
            }

            inline TRowId GetRowCount() const noexcept {
                return RowCount_;
            }

            inline ui64 GetDataSize() const noexcept {
                return DataSize_;
            }

            TString ToString() const {
                return TStringBuilder() << "PageId: " << GetPageId() << " RowCount: " << GetRowCount() << " DataSize: " << GetDataSize();
            }
        } Y_PACKED;

        static_assert(sizeof(TShortChild) == 20, "Invalid TBtreeIndexNode TShortChild size");

        struct TChild {
            TPageId PageId_;
            TRowId RowCount_;
            ui64 DataSize_;
            ui64 GroupDataSize_;
            TRowId ErasedRowCount_;

            auto operator<=>(const TChild&) const = default;

            inline TPageId GetPageId() const noexcept {
                return PageId_;
            }

            inline TRowId GetRowCount() const noexcept {
                return RowCount_;
            }

            inline ui64 GetDataSize() const noexcept {
                return DataSize_;
            }

            inline ui64 GetGroupDataSize() const noexcept {
                return GroupDataSize_;
            }

            inline TRowId GetErasedRowCount() const noexcept {
                return ErasedRowCount_;
            }

            inline TRowId GetNonErasedRowCount() const noexcept {
                return RowCount_ - ErasedRowCount_;
            }

            inline ui64 GetTotalDataSize() const noexcept {
                return DataSize_ + GroupDataSize_;
            }

            TString ToString() const {
                TStringBuilder result;
                result << "PageId: " << GetPageId() << " RowCount: " << GetRowCount() << " DataSize: " << GetDataSize();
                if (GetGroupDataSize()) {
                    result << " GroupDataSize: " << GetGroupDataSize();
                }
                result << " ErasedRowCount: " << GetErasedRowCount();
                return result;
            }
        } Y_PACKED;

        static_assert(sizeof(TChild) == 36, "Invalid TBtreeIndexNode TChild size");

        static_assert(offsetof(TChild, PageId_) == offsetof(TShortChild, PageId_));
        static_assert(offsetof(TChild, RowCount_) == offsetof(TShortChild, RowCount_));
        static_assert(offsetof(TChild, DataSize_) == offsetof(TShortChild, DataSize_));

        struct TShortChildV2 {
            TPageOffset Offset_; // 8 bytes — byte offset or page index
            ui64 Size_;          // 8 bytes — page body size
            ui32 Crc32_;         // 4 bytes
            TRowId RowCount_;    // 8 bytes  (cumulative)
            ui64 DataSize_;      // 8 bytes  (cumulative)

            auto operator<=>(const TShortChildV2&) const = default;

            inline TPageOffset GetOffset() const noexcept {
                return Offset_;
            }

            inline ui64 GetSize() const noexcept {
                return Size_;
            }

            inline ui32 GetCrc32() const noexcept {
                return Crc32_;
            }

            inline TRowId GetRowCount() const noexcept {
                return RowCount_;
            }

            inline ui64 GetDataSize() const noexcept {
                return DataSize_;
            }

            TPageLocation GetLocation(EPage type) const noexcept {
                return {Offset_, Size_, type, Crc32_};
            }

            TString ToString() const {
                return TStringBuilder() << "Offset: " << GetOffset() << " Size: " << GetSize()
                    << " RowCount: " << GetRowCount() << " DataSize: " << GetDataSize();
            }
        } Y_PACKED;

        static_assert(sizeof(TShortChildV2) == 36, "Invalid TBtreeIndexNode TShortChildV2 size");

        struct TChildV2 {
            TPageOffset Offset_;    // 8 bytes — byte offset or page index
            ui64 Size_;             // 8 bytes — page body size
            ui32 Crc32_;            // 4 bytes
            TRowId RowCount_;       // 8 bytes  (cumulative)
            ui64 DataSize_;         // 8 bytes  (cumulative)
            ui64 GroupDataSize_;    // 8 bytes  (cumulative)
            TRowId ErasedRowCount_; // 8 bytes  (cumulative)

            auto operator<=>(const TChildV2&) const = default;

            inline TPageOffset GetOffset() const noexcept {
                return Offset_;
            }

            inline ui64 GetSize() const noexcept {
                return Size_;
            }

            inline ui32 GetCrc32() const noexcept {
                return Crc32_;
            }

            inline TRowId GetRowCount() const noexcept {
                return RowCount_;
            }

            inline ui64 GetDataSize() const noexcept {
                return DataSize_;
            }

            inline ui64 GetGroupDataSize() const noexcept {
                return GroupDataSize_;
            }

            inline TRowId GetErasedRowCount() const noexcept {
                return ErasedRowCount_;
            }

            inline TRowId GetNonErasedRowCount() const noexcept {
                return RowCount_ - ErasedRowCount_;
            }

            inline ui64 GetTotalDataSize() const noexcept {
                return DataSize_ + GroupDataSize_;
            }

            TPageLocation GetLocation(EPage type) const noexcept {
                return {Offset_, Size_, type, Crc32_};
            }

            TString ToString() const {
                TStringBuilder result;
                result << "Offset: " << GetOffset() << " Size: " << GetSize()
                    << " RowCount: " << GetRowCount() << " DataSize: " << GetDataSize();
                if (GetGroupDataSize()) {
                    result << " GroupDataSize: " << GetGroupDataSize();
                }
                result << " ErasedRowCount: " << GetErasedRowCount();
                return result;
            }
        } Y_PACKED;

        static_assert(sizeof(TChildV2) == 52, "Invalid TBtreeIndexNode TChildV2 size");

        // Common-field offset compatibility between long and short v2 children
        static_assert(offsetof(TChildV2, Offset_) == offsetof(TShortChildV2, Offset_));
        static_assert(offsetof(TChildV2, Size_) == offsetof(TShortChildV2, Size_));
        static_assert(offsetof(TChildV2, Crc32_) == offsetof(TShortChildV2, Crc32_));
        static_assert(offsetof(TChildV2, RowCount_) == offsetof(TShortChildV2, RowCount_));
        static_assert(offsetof(TChildV2, DataSize_) == offsetof(TShortChildV2, DataSize_));

#pragma pack(pop)

        struct TCellsIter {
            TCellsIter(const char* ptr, TColumns columns)
                : IsNullBitmap(nullptr)
                , Columns(columns)
                , Ptr(ptr)
            {
            }

            TCellsIter(const TIsNullBitmap* isNullBitmap, TColumns columns)
                : IsNullBitmap(isNullBitmap)
                , Columns(columns)
                , Ptr(reinterpret_cast<const char*>(IsNullBitmap) + IsNullBitmap->Length(columns.size()))
            {
            }

            TCellsIter(const TIsNullBitmap* isNullBitmap, TColumns columns, const char* ptr)
                : IsNullBitmap(isNullBitmap)
                , Columns(columns)
                , Ptr(ptr)
            {
            }

            TPos Count() const noexcept
            {
                return Columns.size();
            }

            TCell Next()
            {
                Y_ENSURE(Pos < Columns.size());

                if (IsNullBitmap && IsNullBitmap->IsNull(Pos)) {
                    Pos++;
                    return { };
                }

                TCell result;

                if (Columns[Pos].IsFixed) {
                    result = TCell(Ptr, Columns[Pos].FixedSize);
                } else {
                    Y_ENSURE(IsNullBitmap, "Can't have references in fixed format");
                    auto *ref = TDeref<TDataRef>::At(Ptr);
                    result = TCell(TDeref<const char>::At(Ptr, ref->Offset), ref->Size);
                }
                Ptr += Columns[Pos].FixedSize; // fixed data or data ref size
                Pos++;

                return result;
            }

            TCell At(TPos index)
            {
                Y_ENSURE(Pos == 0, "Shouldn't be used");

                // We may use offset = Columns[index].Offset - index * sizeof(TIndex::TItem) for fixed format
                // But it looks too complicated because this method will be used only for history columns 0, 1, 2
                Y_DEBUG_ABORT_UNLESS(index < 3);

                for (TPos i = 0; i < index; i++) {
                    Next();
                }
                return Next();
            }

            int CompareTo(const TCells key, const TKeyCellDefaults *keyDefaults)
            {
                Y_ENSURE(Pos == 0, "Shouldn't be used");

                for (TPos it = 0; it < Min(key.size(), keyDefaults->Size()); it++) {
                    const TCell left = it < Columns.size() ? Next() : keyDefaults->Defs[it];

                    if (int cmp = CompareTypedCells(left, key[it], keyDefaults->Types[it]))
                        return cmp;
                }

                return key.size() < keyDefaults->Size() ? -1 : 0;
            }

        private:
            const TIsNullBitmap* const IsNullBitmap;
            const TColumns Columns;
            const char* Ptr;
            TPos Pos = 0;
        };

        struct TCellsIterable {
            TCellsIterable(const char* ptr, TColumns columns)
                : IsNullBitmap(nullptr)
                , Columns(columns)
                , Ptr(ptr)
            {
            }

            TCellsIterable(const TIsNullBitmap* isNullBitmap, TColumns columns)
                : IsNullBitmap(isNullBitmap)
                , Columns(columns)
                , Ptr(reinterpret_cast<const char*>(IsNullBitmap) + IsNullBitmap->Length(columns.size()))
            {
            }

            TPos Count() const noexcept
            {
                return Columns.size();
            }

            TCellsIter Iter() const noexcept
            {
                return {IsNullBitmap, Columns, Ptr};
            }

            int CompareTo(const TCells key, const TKeyCellDefaults *keyDefaults) const
            {
                return Iter().CompareTo(key, keyDefaults);
            }

            explicit operator bool() const noexcept
            {
                return Count() > 0;
            }

            void Describe(IOutputStream& out, const TKeyCellDefaults& keyDefaults) const
            {
                out << '{';

                auto iter = Iter();
                for (TPos pos : xrange(iter.Count())) {
                    if (pos != 0) {
                        out << ", ";
                    }
                    TString value;
                    DbgPrintValue(value, iter.Next(), keyDefaults.BasicTypes()[pos]);
                    out << value;
                }

                out << '}';
            }

        private:
            const TIsNullBitmap* IsNullBitmap;
            TColumns Columns;
            const char* Ptr;
        };

    public:
        // Version = 0 didn't have GroupDataSize field
        static const ui16 FormatVersion = 1;

        TBtreeIndexNode(TSharedData raw, bool v2Format)
            : Raw(std::move(raw))
            , IsV2Format(v2Format)
        {
            const auto data = NPage::TLabelWrapper().Read(Raw, v2Format ? EPage::BTreeIndexV2 : EPage::BTreeIndex);

            Y_ENSURE(data == ECodec::Plain && data.Version == FormatVersion);

            Header = TDeref<const THeader>::At(data.Page.data());
            size_t offset = sizeof(THeader);

            if (IsFixedFormat()) {
                Y_ENSURE(Header->KeysSize == static_cast<TPgSize>(Header->KeysCount) * Header->FixedKeySize);
                Keys = TDeref<const TRecordsEntry>::At(Header, offset);
            } else {
                Keys = Raw.data();
                Offsets = TDeref<const TRecordsEntry>::At(Header, offset);
                offset += Header->KeysCount * sizeof(TRecordsEntry);
            }
            offset += Header->KeysSize;

            Children = TDeref<const char>::At(Header, offset);
            offset += (1 + Header->KeysCount) * ChildStructSize();

            Y_ENSURE(offset == data.Page.size());
        }

        NPage::TLabel Label() const noexcept
        {
            return ReadUnaligned<NPage::TLabel>(Raw.data());
        }

        bool IsShortChildFormat() const noexcept
        {
            return Header->IsShortChildFormat;
        }

        bool IsFixedFormat() const noexcept
        {
            return Header->FixedKeySize != Header->MaxFixedKeySize;
        }

        size_t ChildStructSize() const noexcept
        {
            if (IsV2Format) {
                return Header->IsShortChildFormat ? sizeof(TShortChildV2) : sizeof(TChildV2);
            }
            return Header->IsShortChildFormat ? sizeof(TShortChild) : sizeof(TChild);
        }

        TRecIdx GetKeysCount() const noexcept
        {
            return Header->KeysCount;
        }

        TRecIdx GetChildrenCount() const noexcept
        {
            return GetKeysCount() + 1;
        }

        TCellsIterable GetKeyCellsIterable(TRecIdx pos, TColumns columns) const noexcept
        {
            return GetCells<TCellsIterable>(pos, columns);
        }

        TCellsIter GetKeyCellsIter(TRecIdx pos, TColumns columns) const noexcept
        {
            return GetCells<TCellsIter>(pos, columns);
        }

    private:
        const TShortChild& GetShortChildV1(TRecIdx pos) const noexcept
        {
            Y_DEBUG_ABORT_UNLESS(!IsV2Format, "GetShortChildV1 called on v2 node, use GetShortChildV2");
            return *TDeref<const TShortChild>::At(Children, pos * ChildStructSize());
        }

        const TChild& GetChildV1(TRecIdx pos) const
        {
            Y_DEBUG_ABORT_UNLESS(!IsV2Format, "GetChildV2/GetShortChildV2 should be used instead");
            Y_DEBUG_ABORT_UNLESS(!Header->IsShortChildFormat, "GetShortChildV1 should be used instead");
            return *TDeref<const TChild>::At(Children, pos * ChildStructSize());
        }

        const TShortChildV2& GetShortChildV2(TRecIdx pos) const noexcept
        {
            Y_DEBUG_ABORT_UNLESS(IsV2Format, "GetShortChildV2 called on v1 node");
            return *TDeref<const TShortChildV2>::At(Children, pos * ChildStructSize());
        }

        const TChildV2& GetChildV2(TRecIdx pos) const noexcept
        {
            Y_DEBUG_ABORT_UNLESS(IsV2Format, "GetChildV2 called on v1 node");
            Y_DEBUG_ABORT_UNLESS(!Header->IsShortChildFormat, "GetShortChildV2 should be used instead");
            return *TDeref<const TChildV2>::At(Children, pos * ChildStructSize());
        }

        TPageId GetChildV1PageId(TRecIdx pos) const noexcept
        {
            Y_DEBUG_ABORT_UNLESS(!IsV2Format, "GetChildV1PageId called on v2 node");
            return IsShortChildFormat() ? GetShortChildV1(pos).GetPageId()
                                        : GetChildV1(pos).GetPageId();
        }

        /// Returns the child's inline TPageLocation (v2 only).
        TPageLocation GetChildV2Location(TRecIdx pos, EPage type) const noexcept
        {
            Y_DEBUG_ABORT_UNLESS(IsV2Format, "GetChildV2Location called on V1 node");
            return IsShortChildFormat() ? GetShortChildV2(pos).GetLocation(type)
                                        : GetChildV2(pos).GetLocation(type);
        }

    public:
        /// Returns the child at pos as a version-agnostic TPageRef.
        /// V2 children carry byte-offset TPageLocation inline.
        /// V1 children carry TPageId (resolve via ResolvePageLocation for data pages
        /// and ResolveIndexPageLocation for index pages).
        TPageRef GetChild(TRecIdx pos, bool isLeafLevel) const noexcept {
            if (IsV2Format) {
                auto type = isLeafLevel ? EPage::DataPage : EPage::BTreeIndexV2;
                return GetChildV2Location(pos, type);
            }
            return GetChildV1PageId(pos);
        }

        TRowId GetChildRowCount(TRecIdx pos) const noexcept
        {
            if (IsV2Format) {
                return IsShortChildFormat() ? GetShortChildV2(pos).GetRowCount()
                                            : GetChildV2(pos).GetRowCount();
            }
            return IsShortChildFormat() ? GetShortChildV1(pos).GetRowCount()
                                        : GetChildV1(pos).GetRowCount();
        }

        template<typename TPartType>
        TPageLocation GetChildLocation(TRecIdx pos, bool isLeafLevel, const TPartType* part, TGroupId groupId) const {
            auto ref = GetChild(pos, isLeafLevel);
            if (auto* loc = std::get_if<TPageLocation>(&ref)) {
                return *loc;
            }
            return isLeafLevel
                ? part->GetPageLocation(std::get<TPageId>(ref), groupId)
                : part->GetIndexPageLocation(std::get<TPageId>(ref), groupId);
        }

        TString ChildToString(TRecIdx pos) const {
            if (IsV2Format) {
                return IsShortChildFormat() ? GetShortChildV2(pos).ToString()
                                            : GetChildV2(pos).ToString();
            }
            return IsShortChildFormat() ? GetShortChildV1(pos).ToString()
                                        : GetChildV1(pos).ToString();
        }

        /// Version-aware data size access for short children.
        ui64 GetChildDataSize(TRecIdx pos) const noexcept
        {
            if (IsV2Format) {
                return IsShortChildFormat() ? GetShortChildV2(pos).GetDataSize()
                                            : GetChildV2(pos).GetDataSize();
            }
            return IsShortChildFormat() ? GetShortChildV1(pos).GetDataSize()
                                        : GetChildV1(pos).GetDataSize();
        }

        /// Version-aware cumulative row count for the child at pos.
        TRowId GetChildNonErasedRowCount(TRecIdx pos) const noexcept
        {
            if (IsV2Format) {
                return IsShortChildFormat() ? GetShortChildV2(pos).GetRowCount()
                                            : GetChildV2(pos).GetNonErasedRowCount();
            }
            return IsShortChildFormat() ? GetShortChildV1(pos).GetRowCount()
                                        : GetChildV1(pos).GetNonErasedRowCount();
        }

        /// Version-aware previous child cumulative data size.
        ui64 GetPrevChildDataSize(TRecIdx pos) const noexcept
        {
            if (pos == 0) return 0;
            if (IsV2Format) {
                return IsShortChildFormat() ? GetShortChildV2(pos - 1).GetDataSize()
                                            : GetChildV2(pos - 1).GetDataSize();
            }
            return IsShortChildFormat() ? GetShortChildV1(pos - 1).GetDataSize()
                                        : GetChildV1(pos - 1).GetDataSize();
        }

        /// Version-aware previous child non-erased row count.
        TRowId GetPrevChildNonErasedRowCount(TRecIdx pos) const noexcept
        {
            if (pos == 0) return 0;
            if (IsV2Format) {
                return IsShortChildFormat() ? GetShortChildV2(pos - 1).GetRowCount()
                                            : GetChildV2(pos - 1).GetNonErasedRowCount();
            }
            return IsShortChildFormat() ? GetShortChildV1(pos - 1).GetRowCount()
                                        : GetChildV1(pos - 1).GetNonErasedRowCount();
        }

        ui64 GetChildTotalDataSize(TRecIdx pos) const noexcept
        {
            if (IsV2Format) {
                return IsShortChildFormat() ? GetShortChildV2(pos).GetDataSize()
                                            : GetChildV2(pos).GetTotalDataSize();
            }
            return IsShortChildFormat() ? GetShortChildV1(pos).GetDataSize()
                                        : GetChildV1(pos).GetTotalDataSize();
        }

        static bool Has(TRowId rowId, TRowId beginRowId, TRowId endRowId) noexcept {
            return beginRowId <= rowId && rowId < endRowId;
        }

        TRecIdx Seek(TRowId rowId, std::optional<TRecIdx> on = { }) const
        {
            const TRecIdx childrenCount = GetChildrenCount();
            if (on && on >= childrenCount) {
                Y_DEBUG_ABORT("Should point to some child");
                on = { };
            }

            auto range = xrange(0u, childrenCount);
            const auto cmp = [this](TRowId rowId, TPos pos) {
                return rowId < GetChildRowCount(pos);
            };

            TRecIdx result;
            if (!on) {
                // Will do a full binary search on full range
            } else if (GetChildRowCount(*on) <= rowId) {
                // Try a short linear search first
                result = *on;
                for (int linear = 0; linear < 4; ++linear) {
                    result++;
                    Y_ENSURE(result < childrenCount, "Should always seek some child");
                    if (GetChildRowCount(result) > rowId) {
                        return result;
                    }
                }

                // Will do a binary search from the next record
                range = xrange(result + 1, childrenCount);
            } else { // Children[*on].Count > rowId
                // Try a short linear search first
                result = *on;
                for (int linear = 0; linear < 4; ++linear) {
                    if (result == 0) {
                        return 0;
                    }
                    if (GetChildRowCount(result - 1) <= rowId) {
                        return result;
                    }
                    result--;
                }

                // Will do a binary search up to current record
                range = xrange(0u, result);
            }

            result = *std::upper_bound(range.begin(), range.end(), rowId, cmp);

            Y_ENSURE(result < childrenCount, "Should always seek some child");
            return result;
        }

        static bool Has(ESeek seek, TCells key, TCellsIterable beginKey, TCellsIterable endKey, const TKeyCellDefaults *keyDefaults)
        {
            Y_ENSURE(key);
            Y_UNUSED(seek);

            return (!beginKey || beginKey.CompareTo(key, keyDefaults) <= 0)
                && (!endKey || endKey.CompareTo(key, keyDefaults) > 0);
        }

        /**
        * Searches for the first child that may contain given key with specified seek mode
        *
        * Result is approximate and may be off by one page
        */
        TRecIdx Seek(ESeek seek, TCells key, TColumns columns, const TKeyCellDefaults *keyDefaults) const
        {
            Y_ENSURE(key);
            Y_UNUSED(seek);

            const auto range = xrange(0u, GetKeysCount());

            const auto cmp = [this, columns, keyDefaults](TCells key, TPos pos) {
                return GetKeyCellsIter(pos, columns).CompareTo(key, keyDefaults) > 0;
            };

            // find a first key greater than the given key and then go to its left child
            // if such a key doesn't exist, go to the last child
            return *std::upper_bound(range.begin(), range.end(), key, cmp);
        }

        static bool HasReverse(ESeek seek, TCells key, TCellsIterable beginKey, TCellsIterable endKey, const TKeyCellDefaults *keyDefaults)
        {
            Y_ENSURE(key);

            // ESeek::Upper can skip a page with given key
            const bool endKeyExclusive = seek != ESeek::Upper;
            return (!beginKey || beginKey.CompareTo(key, keyDefaults) <= 0)
                && (!endKey || endKey.CompareTo(key, keyDefaults) >= endKeyExclusive);
        }

        /**
        * Searches for the first child (in reverse) that may contain given key with specified seek mode
        *
        * Result is approximate and may be off by one page
        */
        TRecIdx SeekReverse(ESeek seek, TCells key, TColumns columns, const TKeyCellDefaults *keyDefaults) const
        {
            Y_ENSURE(key);

            const auto range = xrange(0u, GetKeysCount());

            switch (seek) {
                case ESeek::Exact:
                case ESeek::Lower: {
                    const auto cmp = [this, columns, keyDefaults](TCells key, TPos pos) {
                        return GetKeyCellsIter(pos, columns).CompareTo(key, keyDefaults) > 0;
                    };
                    // find a first key greater than the given key and then go to its left child
                    // if such a key doesn't exist, go to the last child
                    return *std::upper_bound(range.begin(), range.end(), key, cmp);
                };
                case ESeek::Upper: {
                    const auto cmp = [this, columns, keyDefaults](TPos pos, TCells key) {
                        return GetKeyCellsIter(pos, columns).CompareTo(key, keyDefaults) < 0;
                    };
                    // find a first key equal or greater than the given key and then go to its left child
                    // if such a key doesn't exist, go to the last child
                    return *std::lower_bound(range.begin(), range.end(), key, cmp);
                };
                default:
                    Y_TABLET_ERROR("Unsupported seek mode");
            }
        }

    private:
        template <typename TCellsType>
        TCellsType GetCells(TRecIdx pos, TColumns columns) const
        {
            if (IsFixedFormat()) {
                const char* ptr = TDeref<const char>::At(Keys, pos * Header->FixedKeySize);
                return TCellsType(ptr, columns);
            } else {
                const TIsNullBitmap* isNullBitmap = TDeref<const TIsNullBitmap>::At(Keys, Offsets[pos].Offset);
                return TCellsType(isNullBitmap, columns);
            }
        }

    private:
        TSharedData Raw;
        const THeader* Header = nullptr;
        const void* Keys = nullptr;
        const TRecordsEntry* Offsets = nullptr;
        const void* Children = nullptr;
        bool IsV2Format = false;
    };

    struct TBtreeIndexMeta {
        TPageId RootV1 = Max<TPageId>();
        TPageLocation RootV2 = {};
        TRowId RowCount_ = {};
        ui64 DataSize_ = {};
        ui64 GroupDataSize_ = {};
        TRowId ErasedRowCount_ = {};
        ui32 LevelCountV1 = Max<ui32>();
        ui32 LevelCountV2 = Max<ui32>();
        ui64 IndexSize = 0;
        // The loader removed a root that is still present on disk
        bool HasOtherRootOnDisk = false;

        auto operator<=>(const TBtreeIndexMeta&) const = default;

        /// Root location for v2 format — root page carries full byte-offset location.
        static TPageLocation RootV2Location(ui64 offset, ui64 size, ui32 crc32, EPage type) noexcept {
            return TPageLocation::FromByteOffset(offset, size, type, crc32);
        }

        /// Returns true when the v1 root (page-id reference) is available.
        bool HasRootV1() const noexcept
        {
            return RootV1 != Max<TPageId>();
        }

        /// Returns true when the v2 root (byte-offset location) is available.
        bool HasRootV2() const noexcept
        {
            return RootV2 && RootV2.Offset.IsByteOffset();
        }

        bool HasBothRootsOnDisk() const noexcept {
            return HasOtherRootOnDisk || (HasRootV1() && HasRootV2());
        }

        /// Returns true when a V2-specific level count is available (non-sentinel).
        bool HasLevelCountV2() const noexcept
        {
            return LevelCountV2 != Max<ui32>();
        }

        /// Returns the active tree's level count. V2 takes precedence.
        ui32 LevelCount() const noexcept
        {
            return HasRootV2() ? LevelCountV2 : LevelCountV1;
        }

        /// Returns the root PageId for v1 format, or Max<TPageId>() when v1 root is not available.
        TPageId RootV1PageId() const noexcept
        {
            return RootV1;
        }

        inline TRowId GetRowCount() const noexcept { return RowCount_; }
        inline ui64 GetDataSize() const noexcept { return DataSize_; }
        inline ui64 GetGroupDataSize() const noexcept { return GroupDataSize_; }
        inline TRowId GetErasedRowCount() const noexcept { return ErasedRowCount_; }
        inline TRowId GetNonErasedRowCount() const noexcept { return RowCount_ - ErasedRowCount_; }
        inline ui64 GetTotalDataSize() const noexcept { return DataSize_ + GroupDataSize_; }

        TString ToString() const
        {
            TStringBuilder result;
            result << "RootV1: " << RootV1PageId() << " RootV2: " << RootV2
                << " RowCount: " << GetRowCount() << " DataSize: " << GetDataSize();
            if (GetGroupDataSize()) {
                result << " GroupDataSize: " << GetGroupDataSize();
            }
            result << " ErasedRowCount: " << GetErasedRowCount()
                << " LevelCountV1: " << LevelCountV1 << " LevelCountV2: " << LevelCountV2 << " IndexSize: " << IndexSize;
            return result;
        }
    };
}
