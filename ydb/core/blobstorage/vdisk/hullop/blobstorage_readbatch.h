#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_pdiskctx.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_sector_sealing.h>
#include <ydb/core/blobstorage/vdisk/common/disk_part.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>

#include <util/generic/queue.h>

#include <map>

namespace NKikimr {

    template<typename TValue>
    class TRangeSet {
        using TRange = std::pair<TValue, TValue>;

        TVector<TRange> Ranges;
        TValue Count = TValue();

    public:
        void Set(TValue first, TValue last) {
            Y_DEBUG_ABORT_UNLESS(first <= last);

            auto begin = std::lower_bound(Ranges.begin(), Ranges.end(), first,
                    [](const TRange& x, const TValue& y) { return x.second < y; });

            auto end = std::lower_bound(Ranges.begin(), Ranges.end(), last,
                    [](const TRange& x, const TValue& y) { return x.second < y; });

            for (auto it = begin; it != end; ++it) {
                Count -= it->second - it->first;
            }

            if (begin != Ranges.end() && begin->first <= first) {
                Y_DEBUG_ABORT_UNLESS(first <= begin->second);
                first = begin->first;
                begin->second = Max(begin->second, last);
            }

            if (end != Ranges.end() && end->first <= last) {
                Y_DEBUG_ABORT_UNLESS(last <= end->second);
                Count -= end->second - end->first;
                end->first = Min(end->first, first);
                last = end->second;
                ++end;
            }

            Count += last - first;
            if (begin < end) {
                *begin++ = TRange(first, last);
                Ranges.erase(begin, end);
            } else {
                Ranges.emplace(end, first, last);
            }
        }

        TValue GetCount() const {
            return Count;
        }

        TRange GetEnclosingRange() const {
            return Ranges ? TRange(Ranges.front().first, Ranges.back().second) : TRange(0, 0);
        }

        template<typename TBitMap>
        void ToBitMap(TBitMap& bm) {
            TValue prev;
            for (size_t i = 0; i < Ranges.size(); ++i) {
                const TRange& r = Ranges[i];
                Y_DEBUG_ABORT_UNLESS(i == 0 || prev < r.first);
                prev = r.second;
                bm.Set(r.first, r.second);
            }
        }
    };

    template<typename TPayload>
    class TCompactReadBatcher {
        struct TReadItem {
            TChunkIdx ChunkIdx;
            ui32 Offset;
            ui32 Size;
            TPayload Payload;
            ui64 Serial;
            NKikimrProto::EReplyStatus Status;
            TRcBuf Content;
            TLogoBlobID HugeBlobId;
        };
        using TReadQueue = TDeque<TReadItem>;
        TReadQueue ReadQueue;
        ui64 NextSerial = 0;

        typename TReadQueue::iterator Iterator;

        struct TActiveRequest {
            typename TReadQueue::iterator Begin;
            typename TReadQueue::iterator End;
            // what was asked for, to open a RawSectors result
            ui32 Offset;
            ui32 Size;
            TLogoBlobID BlobId;
        };
        std::map<void *, TActiveRequest> ActiveRequests;
        ui64 NextRequestCookie = 1;

        struct TCompareReadItem {
            bool operator ()(const typename TReadQueue::iterator x, const typename TReadQueue::iterator y) const {
                return x->Serial > y->Serial;
            }
        };
        TPriorityQueue<typename TReadQueue::iterator, TVector<typename TReadQueue::iterator>, TCompareReadItem> ReadyItemQueue;
        ui64 NextReadySerial = 0;

        bool Started = false;

        const TString VDiskLogPrefix;
        const ui32 MaxReadBlockSize;
        const ui32 SeekCostInBytes;
        const double EfficiencyThreshold;

    public:
        TCompactReadBatcher(const TString& prefix, ui32 maxReadBlockSize, ui32 seekCostInBytes, double efficiencyThreshold)
            : VDiskLogPrefix(prefix)
            , MaxReadBlockSize(maxReadBlockSize)
            , SeekCostInBytes(seekCostInBytes)
            , EfficiencyThreshold(efficiencyThreshold)
        {}

        // enqueue read item -- a read from specific chunk at desired position and length; function returns serial
        // number of this request; all results are then reported sequently in ascending order of returned serial
        ui64 AddReadItem(TDiskPart location, TPayload&& payload, TLogoBlobID hugeBlobId) {
            const ui64 serial = NextSerial++;
            ReadQueue.push_back(TReadItem{location.ChunkIdx, location.Offset, location.Size, std::move(payload), serial,
                NKikimrProto::UNKNOWN, {}, hugeBlobId});
            return serial;
        }

        // start batcher operation; no AddReadItem requests allowed beyond this point
        void Start() {
            Y_VERIFY_S(!Started, VDiskLogPrefix);
            Started = true;
            Iterator = ReadQueue.begin();
        }

        // generate new message to send to yard; batcher may generate as much messages as requested, it's job of caller
        // to control maximum number of in flight messages; return nullptr if there is nothing to read more
        std::unique_ptr<NPDisk::TEvChunkRead> GetPendingMessage(NPDisk::TOwner owner, NPDisk::TOwnerRound ownerRound,
                ui8 priorityClass) {
            if (!Started || Iterator == ReadQueue.end()) {
                return nullptr;
            }

            // chunk for which we are batching reads
            const TChunkIdx chunkIdx = Iterator->ChunkIdx;

            // range set of chunk we are going to fetch
            TRangeSet<ui32> range;

            // vector of items we are _NOT_ going to read now
            TVector<TReadItem> otherItems;

            // iterator where we store enqueued items
            typename TReadQueue::iterator outIt = Iterator;

            // the range we are going to read
            std::pair<ui32, ui32> enclosingRange;

            // total number of bytes we are going to read
            ui32 totalBytes = 0;

            // logo blob id for huge blob we are reading
            TLogoBlobID hugeBlobId;

            // current position
            typename TReadQueue::iterator it;
            for (it = Iterator; it != ReadQueue.end(); ++it) {
                if (it->ChunkIdx == chunkIdx && !hugeBlobId) {
                    // try to add this item to range and calculate parameters
                    range.Set(it->Offset, it->Offset + it->Size);
                    const std::pair<ui32, ui32> newEnclosingRange = range.GetEnclosingRange();

                    // calculate new number of bytes we are going to read in single request; if this value exceeds
                    // maximum block size, stop generating request (unless read queue is totally empty)
                    const ui32 newTotalBytes = newEnclosingRange.second - newEnclosingRange.first;
                    Y_VERIFY_S(newTotalBytes, VDiskLogPrefix);
                    if (newTotalBytes > MaxReadBlockSize && outIt != Iterator) {
                        break;
                    }

                    // calculate number of effective bytes (bytes we are going to send to client) and calculate
                    // request efficiency; compare with threshold and break if it is way too low
                    const ui32 effectiveBytes = range.GetCount();
                    double efficiency = (double)effectiveBytes / newTotalBytes;
                    if (efficiency < EfficiencyThreshold) {
                        // this can't be the first item -- as the efficiency for single item is 1.0
                        Y_VERIFY_S(outIt != Iterator, VDiskLogPrefix);
                        break;
                    }

                    // calculate number of extra useless bytes we are going to read if we add this request and check
                    // if it is better to seek than to read these extra bytes
                    const i32 addedUselessBytes = newTotalBytes - (totalBytes + it->Size);
                    if (addedUselessBytes > 0 && (ui32)addedUselessBytes > SeekCostInBytes) {
                        // this can't be the first item too for the same reason as above
                        Y_VERIFY_S(outIt != Iterator, VDiskLogPrefix);
                        break;
                    }

                    // store huge blob id
                    hugeBlobId = it->HugeBlobId;

                    // move item in place
                    *outIt++ = std::move(*it);
                    enclosingRange = newEnclosingRange;
                    totalBytes = newTotalBytes;
                } else {
                    otherItems.push_back(std::move(*it));
                }
            }

            // create message
            const ui32 offset = enclosingRange.first;
            const ui32 size = enclosingRange.second - enclosingRange.first;
            ActiveRequests.emplace(reinterpret_cast<void *>(NextRequestCookie),
                TActiveRequest{Iterator, outIt, offset, size, hugeBlobId});
            auto msg = NActors::MakeEventUnique<NPDisk::TEvChunkRead>(owner, ownerRound, chunkIdx, offset, size, priorityClass,
                    reinterpret_cast<void *>(NextRequestCookie));
            msg->BlobId = hugeBlobId;
            ++NextRequestCookie;

            // move stored items to their place and advance Iterator
            Y_DEBUG_ABORT_UNLESS(it - outIt == static_cast<ssize_t>(otherItems.size()));
            Iterator = outIt;
            std::move(otherItems.begin(), otherItems.end(), Iterator);

            return msg;
        }

        // apply read result; pdiskCtx is needed to open the result of a read sent with RawSectors
        void Apply(NPDisk::TEvChunkReadResult *msg, const TPDiskCtx *pdiskCtx = nullptr) {
            auto& data = msg->Data;

            auto it = ActiveRequests.find(msg->Cookie);
            Y_VERIFY_S(it != ActiveRequests.end(), VDiskLogPrefix);

            if (msg->RawSectors) {
                Y_VERIFY_S(pdiskCtx, VDiskLogPrefix);
                OpenRawSectors(*pdiskCtx, *msg, it->second.Offset, it->second.Size, it->second.BlobId);
            }

            for (auto reqIt = it->second.Begin; reqIt != it->second.End; ++reqIt) {
                TReadItem& item = *reqIt;

                item.Status = msg->Status;
                if (msg->Status == NKikimrProto::OK) {
                    // ensure returned area covers this item
                    Y_VERIFY_S(item.Offset >= msg->Offset && item.Offset + item.Size <= msg->Offset + data.Size(),
                        VDiskLogPrefix);

                    // calculate offset of item inside response
                    const ui32 offset = item.Offset - msg->Offset;

                    // if item is not readable at this point, we return CORRUPTED, so the blob can be restored through scrubbing mechanism
                    if (!data.IsReadable(offset, item.Size)) {
                        item.Status = NKikimrProto::CORRUPTED;
                    } else {
                        item.Content = data.Substr(offset, item.Size);
                    }
                }

                ReadyItemQueue.push(reqIt);
            }

            ActiveRequests.erase(it);
        }

        // try to get result item
        bool GetResultItem(ui64 *serial, TPayload *payload, NKikimrProto::EReplyStatus *status, TRcBuf *content) {
            if (!ReadyItemQueue) {
                return false;
            }

            TReadItem& item = *ReadyItemQueue.top();
            if (item.Serial != NextReadySerial) {
                return false;
            }
            ++NextReadySerial;

            *serial = item.Serial;
            *payload = std::move(item.Payload);
            *status = item.Status;
            *content = std::move(item.Content);

            ReadyItemQueue.pop();

            while (ReadQueue && ReadQueue.front().Serial < NextReadySerial) {
                ReadQueue.pop_front();
            }

            return true;
        }

        void Finish() {
            Started = false;
            Y_VERIFY_S(NextSerial == NextReadySerial, VDiskLogPrefix);
        }
    };

} // NKikimr
