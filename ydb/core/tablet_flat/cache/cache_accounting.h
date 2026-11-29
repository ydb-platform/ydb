#pragma once

#include <ydb/core/tablet_flat/flat_sausage_gut.h>

#include <util/generic/noncopyable.h>

#include <atomic>

namespace NKikimr::NSharedCache {

// Cache-owned counters
class TCacheAccount : private TNonCopyable {
public:
    TCacheAccount() = default;
    ~TCacheAccount();

    void AddBufferBytes(ui64 bytes, bool metadata, bool prepaid) noexcept;
    void RemoveBufferBytes(ui64 bytes, bool metadata) noexcept;
    void RemovePendingBufferBytes(ui64 bytes) noexcept;
    void AddMetadataBytes(ui64 bytes) noexcept;
    void RemoveMetadataBytes(ui64 bytes) noexcept;

    ui64 BufferBytes() const noexcept;
    ui64 MetadataBytes() const noexcept;
    ui64 GetMemoryUsage() const noexcept;
    ui64 PendingBufferBytes() const noexcept;

private:
    std::atomic<ui64> Buffers_{ 0 };
    std::atomic<ui64> MetadataBuffers_{ 0 };
    std::atomic<ui64> Metadata_{ 0 };
    std::atomic<ui64> PendingBuffers_{ 0 };
};

class TCacheAccounting;

// A batch charge settled through the owning cache
class TCachePendingBuffers : private TMoveOnly {
public:
    TCachePendingBuffers() noexcept;
    ~TCachePendingBuffers();
    TCachePendingBuffers(TCachePendingBuffers&& other) noexcept;
    TCachePendingBuffers& operator=(TCachePendingBuffers&& other) noexcept;

    // Register each fresh fetch allocation once, while the caller owns its buffer
    void AccountBuffer(TCacheAccounting accounting, const TSharedData& buffer) noexcept;
    TCachePendingBuffers Take(const TSharedData& buffer) noexcept;
    void Publish(TCacheAccounting accounting) noexcept;
    void Reset(TCacheAccounting accounting) noexcept;

    explicit operator bool() const noexcept {
        return Bytes_ != 0;
    }

private:
    friend class TCacheAccounting;

    TCachePendingBuffers(bool metadata, bool prepaid, ui64 bytes = 0) noexcept;

    ui64 Bytes_ = 0;
    bool Metadata_ = false;
    bool Prepaid_ = false;
};

// A borrowed view of the cache's accounting
class TCacheAccounting {
public:
    explicit TCacheAccounting(TCacheAccount& account) noexcept
        : Account_(account)
    {}

    TCachePendingBuffers TrackPendingBuffers() noexcept;
    TCachePendingBuffers TrackMetadataBuffers() noexcept;

    void ReleaseBuffer(const TSharedData& buffer) noexcept;
    static ui64 MetadataFootprint(const NPageCollection::IPageCollection& collection);
    void AddMetadataBytes(ui64 bytes) noexcept;
    void RemoveMetadataBytes(ui64 bytes) noexcept;

    // Exact after concurrent registration/destruction settles; hard admission uses its own ledger
    ui64 BufferBytes() const noexcept;
    // Metadata objects, Steps and their Raw/Globs allocations
    ui64 MetadataBytes() const noexcept;
    ui64 GetMemoryUsage() const noexcept;
    ui64 PendingBufferBytes() const noexcept;

    TCacheAccount& Account() const noexcept {
        return Account_;
    }

private:
    TCacheAccount& Account_;
};

} // namespace NKikimr::NSharedCache
