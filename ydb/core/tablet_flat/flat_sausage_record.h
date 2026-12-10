#pragma once

#include "flat_sausage_misc.h"
#include "flat_sausage_layout.h"
#include "flat_util_binary.h"
#include "util_basics.h"

#include <util/generic/array_ref.h>
#include <util/system/sanitizers.h>

namespace NKikimr {
namespace NPageCollection {

    class TRecord {
    public:
        TRecord(ui32 group): Group(group) { }

        ui32 Pages() const
        {
            return Index.size();
        }

        TRecord& Push(TArrayRef<const TBlobId> blobs)
        {
            Blobs.reserve(Blobs.size() + blobs.size());

            for (auto &one: blobs) Blobs.emplace_back(one);

            return *this;
        }

        TRecord& Push(const TBlobId &one)
        {
            return Blobs.emplace_back(one), *this;
        }

        ui32 Push(ui32 type, TArrayRef<const char> body, ui32* crc32 = nullptr)
        {
            Index.push_back({ Offset += body.size(), Inbound.size() });
            const auto c = Checksum(body);
            Extra.push_back({ type, c });

            if (crc32) {
                *crc32 = c;
            }

            return Index.size() - 1;
        }

        ui32 PushSkip(ui64 totalOffset, ui32 type, ui32 pages)
        {
            Y_ENSURE(totalOffset >= Offset,
                "PushSkip: totalOffset " << totalOffset << " less than current Offset " << Offset);

            Index.push_back({ totalOffset, Inbound.size() });
            /* Crc32 stores the net page contribution beyond the skip entry
               itself: (pages - 1) when pages > 0, or 0 for old-format entries.
               Skip entries have no data to checksum, so the field is repurposed.
               The total with skipped pages is MetaPages + sum(Crc32). */
            Extra.push_back({ type, pages ? pages - 1 : 0 });

            Offset = totalOffset;

            return Index.size() - 1;
        }

        ui64 GetOffset() const noexcept { return Offset; }

        void PushInplace(ui32 page, TArrayRef<const char> body)
        {
            Y_ENSURE(Index && page == Index.size() - 1);

            Inbound.append(body.data(), body.size());
            Index.back().Inplace = Inbound.size();
        }

        TSharedData Finish(bool storeDataGroup = false)
        {
            TSharedData raw = TSharedData::Uninitialized(Bytes() + (storeDataGroup ? sizeof(Group) : 0));
            char* ptr = raw.mutable_begin();

            {
                NPageCollection::THeader hdr;

                hdr.Magic = storeDataGroup ? NPageCollection::MagicWithDataGroup : NPageCollection::Magic;
                hdr.Blobs = Blobs.size();
                hdr.Pages = Index.size();

                ::memcpy(ptr, &hdr, sizeof(hdr));
                ptr += sizeof(hdr);
            }

            Add(ptr, Blobs), Add(ptr, Index), Add(ptr, Extra);

            ::memcpy(ptr, Inbound.data(), Inbound.size());
            ptr += Inbound.size();

            if (storeDataGroup) {
                ::memcpy(ptr, &Group, sizeof(Group));
                ptr += sizeof(Group);
            }

            {
                const ui32 crc = Checksum(raw.Slice(0, ptr - raw.begin()));

                ::memcpy(ptr, &crc, sizeof(crc));
                ptr += sizeof(crc);
            }

            Y_ENSURE(ptr == raw.mutable_end());
            NSan::CheckMemIsInitialized(raw.data(), raw.size());

            Blobs.clear();
            Index.clear();
            Extra.clear();
            Offset = 0;
            Inbound = { };

            return raw;
        }

        size_t Bytes() const
        {
            return
                sizeof(THeader) + Inbound.size() + sizeof(ui32)
                + NUtil::NBin::SizeOf(Blobs, Index, Extra);
        }

    private:
        template<typename TVal>
        static inline void Add(char* &ptr, const TVector<TVal> &vec)
        {
            const auto bytes = NUtil::NBin::SizeOf(vec);

            ::memcpy(ptr, vec.data(), bytes);
            ptr += bytes;
        }

    public:
        const ui32 Group = TLargeGlobId::InvalidGroup;

    private:
        TVector<TBlobId> Blobs;
        TVector<TEntry> Index;
        TVector<TExtra> Extra;

        ui64 Offset = 0;
        TString Inbound;
    };
}
}
