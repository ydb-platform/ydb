#pragma once
#include "host.h"

#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

#include <optional>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

class THostMask
{
public:
    class TIterator
    {
        ui32 Remaining = 0;

    public:
        TIterator() = default;
        explicit TIterator(ui32 bits);

        bool operator==(const TIterator& other) const;
        bool operator!=(const TIterator& other) const;

        TIterator& operator++();
        THostIndex operator*() const;
    };

    THostMask() = default;

    static THostMask MakeEmpty();
    static THostMask MakeOne(THostIndex host);
    static THostMask MakeAll(size_t hostCount);
    static THostMask MakeFromRoute(const THostRoute& route);
    static THostMask MakeMask(std::initializer_list<THostIndex> hosts);

    void Set(THostIndex host);
    void Reset(THostIndex host);
    void Update(THostIndex host, bool value);
    [[nodiscard]] bool Get(THostIndex host) const;

    [[nodiscard]] bool Empty() const;
    [[nodiscard]] size_t Count() const;

    [[nodiscard]] THostMask LogicalNot() const;
    [[nodiscard]] THostMask LogicalAnd(THostMask other) const;
    // Returns the union of both masks.
    [[nodiscard]] THostMask Union(THostMask other) const;
    [[nodiscard]] THostMask Exclude(THostMask other) const;

    [[nodiscard]] TIterator begin() const;
    [[nodiscard]] TIterator end() const;
    [[nodiscard]] std::optional<THostIndex> First() const;
    // Returns the index-th host (0-based) in iteration order (low-to-high
    // bit), or std::nullopt if the mask has fewer than `index + 1` hosts.
    [[nodiscard]] std::optional<THostIndex> Nth(size_t index) const;
    [[nodiscard]] TVector<THostIndex> Hosts() const;

    bool operator==(const THostMask& other) const = default;

    bool operator<(const THostMask& other) const
    {
        return Bits < other.Bits;
    }

    [[nodiscard]] TString Print() const;

private:
    explicit THostMask(ui32 bits);

    ui32 Bits = 0;
};

////////////////////////////////////////////////////////////////////////////////

// What is known about the copies of one write on the PBuffer hosts.
struct TWriteHostsState
{
    // A write was sent to the host.
    THostMask Requested;
    // At least one write to the host succeeded: the copy is there.
    THostMask WithCopy;
    // Every write to the host has answered, all of them succeeded.
    THostMask Confirmed;
    // Every write to the host has answered, at least one got an error.
    THostMask Uncertain;

    // Returns hosts with no write request in flight.
    [[nodiscard]] THostMask GetFullyAnswered() const
    {
        return Confirmed.Union(Uncertain);
    }

    // Returns the state of the given hosts only.
    [[nodiscard]] TWriteHostsState Filter(THostMask hosts) const
    {
        return {
            .Requested = Requested.LogicalAnd(hosts),
            .WithCopy = WithCopy.LogicalAnd(hosts),
            .Confirmed = Confirmed.LogicalAnd(hosts),
            .Uncertain = Uncertain.LogicalAnd(hosts)};
    }

    // Adds what has become known about the hosts.
    void Merge(TWriteHostsState other)
    {
        Requested = Requested.Union(other.Requested);
        WithCopy = WithCopy.Union(other.WithCopy);
        Confirmed = Confirmed.Union(other.Confirmed);
        Uncertain = Uncertain.Union(other.Uncertain);
    }
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
