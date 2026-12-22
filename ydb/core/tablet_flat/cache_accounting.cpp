#include "cache_accounting.h"

#include <util/generic/algorithm.h>

#include <utility>

namespace NKikimr::NSharedCache {

TCacheAccount::~TCacheAccount() {
    Y_DEBUG_ABORT_UNLESS(
        !Buffers_.load(std::memory_order_relaxed)
        && !MetadataBuffers_.load(std::memory_order_relaxed)
        && !Metadata_.load(std::memory_order_relaxed)
        && !PendingBuffers_.load(std::memory_order_relaxed));
}

void TCacheAccount::AddBufferBytes(ui64 bytes, bool metadata, bool prepaid) noexcept {
    if (prepaid) {
        // The subsequent buffer charge publishes the prepayment to maintenance
        PendingBuffers_.fetch_add(bytes, std::memory_order_relaxed);
    }
    if (metadata) {
        MetadataBuffers_.fetch_add(bytes, std::memory_order_relaxed);
    }
    Buffers_.fetch_add(bytes, std::memory_order_release);
}

void TCacheAccount::RemoveBufferBytes(ui64 bytes, bool metadata) noexcept {
    if (metadata) {
        MetadataBuffers_.fetch_sub(bytes, std::memory_order_relaxed);
    }
    Buffers_.fetch_sub(bytes, std::memory_order_relaxed);
}

void TCacheAccount::RemovePendingBufferBytes(ui64 bytes) noexcept {
    PendingBuffers_.fetch_sub(bytes, std::memory_order_release);
}

void TCacheAccount::AddMetadataBytes(ui64 bytes) noexcept {
    Metadata_.fetch_add(bytes, std::memory_order_relaxed);
}

void TCacheAccount::RemoveMetadataBytes(ui64 bytes) noexcept {
    Metadata_.fetch_sub(bytes, std::memory_order_relaxed);
}

ui64 TCacheAccount::BufferBytes() const noexcept {
    const ui64 all = Buffers_.load(std::memory_order_relaxed);
    const ui64 metadata = MetadataBuffers_.load(std::memory_order_relaxed);
    return all - Min(all, metadata);
}

ui64 TCacheAccount::MetadataBytes() const noexcept {
    return Metadata_.load(std::memory_order_relaxed)
        + MetadataBuffers_.load(std::memory_order_relaxed);
}

ui64 TCacheAccount::GetMemoryUsage() const noexcept {
    return Buffers_.load(std::memory_order_acquire) + Metadata_.load(std::memory_order_relaxed);
}

ui64 TCacheAccount::PendingBufferBytes() const noexcept {
    return PendingBuffers_.load(std::memory_order_acquire);
}

void TCacheAccounting::ReleaseBuffer(const TSharedData& buffer) noexcept {
    if (const ui64 bytes = buffer.GetAllocationSize()) {
        Account_.RemoveBufferBytes(bytes, false);
    }
}

ui64 TCacheAccounting::MetadataFootprint(const NPageCollection::IPageCollection& collection) {
    const ui64 footprint = collection.GetMetadataMemoryUsage();
    Y_DEBUG_ABORT_UNLESS(
        footprint >= collection.GetMetadataBuffer().GetAllocationSize(),
        "Metadata footprint omits its backing allocation");
    return footprint;
}

void TCacheAccounting::AddMetadataBytes(ui64 bytes) noexcept {
    Account_.AddMetadataBytes(bytes);
}

void TCacheAccounting::RemoveMetadataBytes(ui64 bytes) noexcept {
    Account_.RemoveMetadataBytes(bytes);
}

ui64 TCacheAccounting::BufferBytes() const noexcept {
    return Account_.BufferBytes();
}

ui64 TCacheAccounting::MetadataBytes() const noexcept {
    return Account_.MetadataBytes();
}

ui64 TCacheAccounting::GetMemoryUsage() const noexcept {
    return Account_.GetMemoryUsage();
}

ui64 TCacheAccounting::PendingBufferBytes() const noexcept {
    return Account_.PendingBufferBytes();
}

TCachePendingBuffers TCacheAccounting::TrackPendingBuffers() noexcept {
    return TCachePendingBuffers(false, true);
}

TCachePendingBuffers TCacheAccounting::TrackMetadataBuffers() noexcept {
    return TCachePendingBuffers(true, false);
}

TCachePendingBuffers::TCachePendingBuffers() noexcept = default;

TCachePendingBuffers::~TCachePendingBuffers() {
    Y_DEBUG_ABORT_UNLESS(!Bytes_);
}

TCachePendingBuffers::TCachePendingBuffers(bool metadata, bool prepaid, ui64 bytes) noexcept
    : Bytes_(bytes)
    , Metadata_(metadata)
    , Prepaid_(prepaid)
{}

TCachePendingBuffers::TCachePendingBuffers(TCachePendingBuffers&& other) noexcept
    : Bytes_(std::exchange(other.Bytes_, 0))
    , Metadata_(other.Metadata_)
    , Prepaid_(other.Prepaid_)
{}

TCachePendingBuffers& TCachePendingBuffers::operator=(TCachePendingBuffers&& other) noexcept {
    if (this != &other) {
        Y_DEBUG_ABORT_UNLESS(!Bytes_);
        Bytes_ = std::exchange(other.Bytes_, 0);
        Metadata_ = other.Metadata_;
        Prepaid_ = other.Prepaid_;
    }
    return *this;
}

void TCachePendingBuffers::AccountBuffer(
    TCacheAccounting accounting,
    const TSharedData& buffer) noexcept
{
    const ui64 bytes = buffer.GetAllocationSize();
    accounting.Account().AddBufferBytes(bytes, Metadata_, Prepaid_);
    Bytes_ += bytes;
}

TCachePendingBuffers TCachePendingBuffers::Take(const TSharedData& buffer) noexcept {
    if (!Bytes_) {
        return {};
    }
    Y_ABORT_UNLESS(buffer.data());
    const ui64 bytes = buffer.GetAllocationSize();
    Y_ABORT_UNLESS(bytes <= Bytes_);
    Bytes_ -= bytes;
    return TCachePendingBuffers(Metadata_, Prepaid_, bytes);
}

void TCachePendingBuffers::Publish(TCacheAccounting accounting) noexcept {
    const ui64 bytes = std::exchange(Bytes_, 0);
    if (Prepaid_ && bytes) {
        accounting.Account().RemovePendingBufferBytes(bytes);
    }
}

void TCachePendingBuffers::Reset(TCacheAccounting accounting) noexcept {
    if (Bytes_) {
        accounting.Account().RemoveBufferBytes(Bytes_, Metadata_);
    }
    Publish(accounting);
}

} // namespace NKikimr::NSharedCache
