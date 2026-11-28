#include "cache_accounting.h"

#include <util/generic/algorithm.h>

#include <utility>

namespace NKikimr::NSharedCache {

TCacheAccount::~TCacheAccount() {
    Y_DEBUG_ABORT_UNLESS(!Buffers_.load(std::memory_order_relaxed)
        && !MetadataBuffers_.load(std::memory_order_relaxed)
        && !Metadata_.load(std::memory_order_relaxed)
        && !PendingBuffers_.load(std::memory_order_relaxed));
}

void TCacheAccount::AddBufferBytes(ui64 bytes, bool metadata) noexcept {
    if (metadata) {
        MetadataBuffers_.fetch_add(bytes, std::memory_order_relaxed);
    }
    Buffers_.fetch_add(bytes, std::memory_order_release);
}

void TCacheAccount::RemoveBufferBytes(ui64 bytes, ui64 metadataBytes) noexcept {
    if (metadataBytes) {
        MetadataBuffers_.fetch_sub(metadataBytes, std::memory_order_relaxed);
    }
    Buffers_.fetch_sub(bytes, std::memory_order_relaxed);
}

void TCacheAccounting::ReleaseBuffer(const TSharedData& buffer, bool metadata) noexcept {
    if (const ui64 bytes = buffer.GetAllocationSize()) {
        Account_.RemoveBufferBytes(bytes, metadata ? bytes : 0);
    }
}

ui64 TCacheAccounting::MetadataFootprint(const NPageCollection::IPageCollection& collection) {
    const ui64 footprint = collection.GetMetadataMemoryUsage();
    Y_ENSURE(
        footprint >= collection.GetMetadataBuffer().GetAllocationSize(),
        "Metadata footprint omits its backing allocation");
    return footprint;
}

void TCacheAccounting::AddMetadataBytes(ui64 bytes) noexcept {
    Account_.Metadata_.fetch_add(bytes, std::memory_order_relaxed);
}

void TCacheAccounting::RemoveMetadataBytes(ui64 bytes) noexcept {
    Account_.Metadata_.fetch_sub(bytes, std::memory_order_relaxed);
}

ui64 TCacheAccounting::BufferBytes() const noexcept {
    const ui64 all = Account_.Buffers_.load(std::memory_order_relaxed);
    const ui64 metadata = Account_.MetadataBuffers_.load(std::memory_order_relaxed);
    return all - Min(all, metadata);
}

ui64 TCacheAccounting::MetadataBytes() const noexcept {
    return Account_.Metadata_.load(std::memory_order_relaxed)
        + Account_.MetadataBuffers_.load(std::memory_order_relaxed);
}

ui64 TCacheAccounting::GetMemoryUsage() const noexcept {
    return Account_.Buffers_.load(std::memory_order_acquire)
        + Account_.Metadata_.load(std::memory_order_relaxed);
}

ui64 TCacheAccounting::PendingBufferBytes() const noexcept {
    return Account_.PendingBuffers_.load(std::memory_order_acquire);
}

TCachePendingBuffers TCacheAccounting::TrackPendingBuffers() noexcept {
    return TCachePendingBuffers(Account_, true);
}

TCachePendingBuffers TCacheAccounting::TrackMetadataBuffers() noexcept {
    return TCachePendingBuffers(Account_, false);
}

TCachePendingBuffers::TCachePendingBuffers() noexcept = default;

TCachePendingBuffers::~TCachePendingBuffers() {
    Reset();
}

TCachePendingBuffers::TCachePendingBuffers(
    TCacheAccount& account, bool prepaid, ui64 bytes, ui64 metadataBytes) noexcept
    : Account_(&account)
    , Bytes_(bytes)
    , MetadataBytes_(metadataBytes)
    , Prepaid_(prepaid) {}

TCachePendingBuffers::TCachePendingBuffers(TCachePendingBuffers&& other) noexcept
    : Account_(std::exchange(other.Account_, nullptr))
    , Bytes_(std::exchange(other.Bytes_, 0))
    , MetadataBytes_(std::exchange(other.MetadataBytes_, 0))
    , Prepaid_(other.Prepaid_) {}

TCachePendingBuffers& TCachePendingBuffers::operator=(TCachePendingBuffers&& other) noexcept {
    if (this != &other) {
        Reset();
        Account_ = std::exchange(other.Account_, nullptr);
        Bytes_ = std::exchange(other.Bytes_, 0);
        MetadataBytes_ = std::exchange(other.MetadataBytes_, 0);
        Prepaid_ = other.Prepaid_;
    }
    return *this;
}

void TCachePendingBuffers::AccountBuffer(const TSharedData& buffer, bool metadata) noexcept {
    Y_DEBUG_ABORT_UNLESS(Account_);
    const ui64 bytes = buffer.GetAllocationSize();
    if (Prepaid_) {
        // The subsequent buffer charge publishes the prepayment to maintenance
        Account_->PendingBuffers_.fetch_add(bytes, std::memory_order_relaxed);
    }
    Account_->AddBufferBytes(bytes, metadata);
    Bytes_ += bytes;
    MetadataBytes_ += metadata ? bytes : 0;
}

TCachePendingBuffers::TBuffer TCachePendingBuffers::Take(
    TSharedData& buffer, bool metadata) noexcept {
    if (!Account_) {
        return { std::move(buffer), {} };
    }
    Y_ABORT_UNLESS(buffer.data());
    const ui64 bytes = buffer.GetAllocationSize();
    const ui64 metadataBytes = metadata ? bytes : 0;
    Y_ABORT_UNLESS(bytes <= Bytes_
        && metadataBytes <= MetadataBytes_
        && bytes - metadataBytes <= Bytes_ - MetadataBytes_);
    Bytes_ -= bytes;
    MetadataBytes_ -= metadataBytes;
    return { std::move(buffer), TCachePendingBuffers(*Account_, Prepaid_, bytes, metadataBytes) };
}

void TCachePendingBuffers::Publish() noexcept {
    if (Account_) {
        if (Prepaid_ && Bytes_) {
            Account_->PendingBuffers_.fetch_sub(Bytes_, std::memory_order_release);
        }
        Bytes_ = 0;
        MetadataBytes_ = 0;
        Account_ = nullptr;
    }
}

void TCachePendingBuffers::Reset() noexcept {
    if (Bytes_) {
        Account_->RemoveBufferBytes(Bytes_, MetadataBytes_);
    }
    Publish();
}

} // namespace NKikimr::NSharedCache
