#pragma once

#include "flat_sausage_gut.h"

#include <atomic>

namespace NKikimr::NSharedCache {

class TCacheAccounting;
class TCachePendingBuffers;

// Cache-owned counters borrowed by views and charge tokens
class TCacheAccount {
public:
    TCacheAccount() = default;
    ~TCacheAccount();
    TCacheAccount(const TCacheAccount&) = delete;
    TCacheAccount& operator=(const TCacheAccount&) = delete;

private:
    friend class TCacheAccounting;
    friend class TCachePendingBuffers;

    void AddBufferBytes(ui64 bytes, bool metadata) noexcept;
    void RemoveBufferBytes(ui64 bytes, ui64 metadataBytes) noexcept;

    std::atomic<ui64> Buffers_{ 0 };
    std::atomic<ui64> MetadataBuffers_{ 0 };
    std::atomic<ui64> Metadata_{ 0 };
    std::atomic<ui64> PendingBuffers_{ 0 };
};

// Refunds a batch charge while the owning cache is alive
class TCachePendingBuffers {
public:
    struct TBuffer;

    TCachePendingBuffers() noexcept;
    ~TCachePendingBuffers();
    TCachePendingBuffers(TCachePendingBuffers&& other) noexcept;
    TCachePendingBuffers& operator=(TCachePendingBuffers&& other) noexcept;
    TCachePendingBuffers(const TCachePendingBuffers&) = delete;
    TCachePendingBuffers& operator=(const TCachePendingBuffers&) = delete;

    // Register each fresh fetch allocation once, while the caller owns its buffer
    void AccountBuffer(const TSharedData& buffer, bool metadata = false) noexcept;
    TBuffer Take(TSharedData& buffer, bool metadata = false) noexcept;
    // The resident cache item takes over the charge
    void Publish() noexcept;
    void Reset() noexcept;

    explicit operator bool() const noexcept {
        return Bytes_ != 0;
    }

private:
    friend class TCacheAccounting;

    TCachePendingBuffers(
        TCacheAccount& account, bool prepaid, ui64 bytes = 0, ui64 metadataBytes = 0) noexcept;

    TCacheAccount* Account_ = nullptr;
    ui64 Bytes_ = 0;
    ui64 MetadataBytes_ = 0;
    bool Prepaid_ = false;
};

struct TCachePendingBuffers::TBuffer {
    TSharedData Data;
    TCachePendingBuffers Pending;
};

// A borrowed view of the cache's accounting
class TCacheAccounting {
public:
    explicit TCacheAccounting(TCacheAccount& account) noexcept
        : Account_(account) {}

    TCachePendingBuffers TrackPendingBuffers() noexcept;
    TCachePendingBuffers TrackMetadataBuffers() noexcept;

    void ReleaseBuffer(const TSharedData& buffer, bool metadata = false) noexcept;
    static ui64 MetadataFootprint(const NPageCollection::IPageCollection& collection);
    void AddMetadataBytes(ui64 bytes) noexcept;
    void RemoveMetadataBytes(ui64 bytes) noexcept;

    // Exact after concurrent registration/destruction settles; hard admission uses its own ledger
    ui64 BufferBytes() const noexcept;
    // Metadata objects, Steps and their Raw/Globs allocations
    ui64 MetadataBytes() const noexcept;
    ui64 GetMemoryUsage() const noexcept;
    ui64 PendingBufferBytes() const noexcept;

private:
    TCacheAccount& Account_;
};

} // namespace NKikimr::NSharedCache
