#include "memtable_collection.h"

namespace NKikimr::NMemory {

TMemTableMemoryConsumer::TMemTableMemoryConsumer(TActorId owner, ui32 table, std::weak_ptr<TMemTableMemoryConsumersCollection> collection)
    : Collection(std::move(collection))
    , Owner(owner)
    , Table(table)
{}

ui64 TMemTableMemoryConsumer::GetConsumption() const {
    const i64 consumption = Consumption.load(std::memory_order_relaxed);
    return consumption == DetachedConsumption ? 0 : consumption;
}

void TMemTableMemoryConsumer::SetReport(TConsumerReport report) {
    if (auto collection = Collection.lock()) {
        const i64 used = static_cast<i64>(Min<ui64>(report.Used, Max<i64>()));
        i64 before = Consumption.load(std::memory_order_relaxed);
        while (before != DetachedConsumption && before != used) {
            const i64 delta = used - before;
            // Charge growth before the release CAS publishes it to detach
            if (delta > 0) {
                collection->TotalConsumption.fetch_add(delta, std::memory_order_relaxed);
            }
            if (Consumption.compare_exchange_strong(
                    before, used, std::memory_order_acq_rel, std::memory_order_relaxed))
            {
                if (delta < 0) {
                    collection->TotalConsumption.fetch_sub(-delta, std::memory_order_relaxed);
                }
                return;
            }
            if (delta > 0) {
                collection->TotalConsumption.fetch_sub(delta, std::memory_order_relaxed);
            }
        }
    }
}

ui64 TMemTableMemoryConsumer::Detach() {
    return Max<i64>(0, Consumption.exchange(DetachedConsumption, std::memory_order_acquire));
}

TMemTableMemoryConsumersCollection::TMemTableMemoryConsumersCollection(TIntrusivePtr<::NMonitoring::TDynamicCounters> counters)
    : MemTableTotalBytesCounter(counters->GetCounter("Consumer/MemTable/Total"))
    , MemTableCompactingBytesCounter(counters->GetCounter("Consumer/MemTable/Compacting"))
    , MemTableCompactedBytesCounter(counters->GetCounter("Consumer/MemTable/Compacted", true))
{}

TMemTableMemoryConsumersCollection::~TMemTableMemoryConsumersCollection() {
    MemTableTotalBytesCounter->Set(0);
}

TIntrusivePtr<TMemTableMemoryConsumer> TMemTableMemoryConsumersCollection::Register(TActorId owner, ui32 table) {
    auto &ptr = Consumers[{owner, table}];
    if (!ptr) {
        ptr = MakeIntrusive<TMemTableMemoryConsumer>(owner, table, weak_from_this());
        NonCompacting.insert(ptr);
    }
    return ptr;
}

void TMemTableMemoryConsumersCollection::Unregister(TActorId owner, ui32 table) {
    auto it = Consumers.find({owner, table});
    if (it != Consumers.end()) {
        auto& consumer = it->second;
        CompactionComplete(consumer);
        TotalConsumption.fetch_sub(consumer->Detach(), std::memory_order_relaxed);
        Y_DEBUG_ABORT_UNLESS(NonCompacting.contains(consumer));
        NonCompacting.erase(consumer);
        Consumers.erase(it);
    }
}

ui32 TMemTableMemoryConsumersCollection::CompactionComplete(TIntrusivePtr<TMemTableMemoryConsumer> consumer) {
    auto it = Compacting.find(consumer);
    if (it != Compacting.end()) {
        ui32 table = it->first->Table;
        MemTableCompactedBytesCounter->Add(it->second);
        ChangeTotalCompacting(-it->second);
        NonCompacting.insert(it->first);
        Compacting.erase(it);
        return table;
    }
    return Max<ui32>();
}

TVector<std::pair<TIntrusivePtr<TMemTableMemoryConsumer>, ui64>> TMemTableMemoryConsumersCollection::SelectForCompaction(ui64 limitBytes) {
    TVector<std::pair<TIntrusivePtr<TMemTableMemoryConsumer>, ui64>> result;

    const ui64 totalConsumption = TotalConsumption.load(std::memory_order_relaxed);
    const ui64 toCompact = totalConsumption > limitBytes ? totalConsumption - limitBytes : 0;
    if (toCompact <= TotalCompacting) {
        // nothing to compact more
        return result;
    }

    for (const auto &consumer : NonCompacting) {
        ui64 consumption = consumer->GetConsumption();
        if (consumption) {
            result.emplace_back(consumer, consumption);
        }
    }

    Sort(result, [](const auto &x, const auto &y) { return x.second > y.second; });

    size_t take = 0;
    for (auto it = result.begin(); it != result.end() && toCompact > TotalCompacting; it++) {
        auto consumer = it->first;

        Compacting[consumer] = it->second;
        Y_ABORT_UNLESS(NonCompacting.erase(consumer));

        ChangeTotalCompacting(it->second);

        take++;
    }

    result.resize(take);
    return result;
}

TConsumerReport TMemTableMemoryConsumersCollection::GetReport() const {
    const ui64 consumption = TotalConsumption.load(std::memory_order_relaxed);
    // Publish the same snapshot to the legacy gauge
    MemTableTotalBytesCounter->Set(Min<ui64>(consumption, Max<i64>()));
    return {
        .Used = consumption,
        .Demand = consumption,
        .Reclaimable = consumption,
    };
}

void TMemTableMemoryConsumersCollection::ChangeTotalCompacting(ui64 delta) {
    ui64 compacting = (TotalCompacting += delta);
    MemTableCompactingBytesCounter->Set(compacting);
}

}