#pragma once

#include "line_read.h"

#include <util/digest/city.h>
#include <util/folder/path.h>

namespace NActors {
    // Managed under the payload mapping's exclusive lock. One descriptor per
    // storage key, shared across all retained generations of the same schema.
    class TSharedMetricCatalog {
    public:
        struct TDescriptor {
            TLineKey Key;
            TLineMeta Meta;
        };

        explicit TSharedMetricCatalog(const TString& poolPath);

        const TDescriptor* RetainRecovered(uint128 key, std::span<const TLabel> commonLabels);
        bool RetainWriter(uint128 key, const TLineKey& line, const TLineMeta& meta);
        void Release(uint128 key);
        void RemoveOrphans() const;

    private:
        struct TEntry {
            size_t References = 0;
            std::optional<TDescriptor> Descriptor;
        };

        TFsPath Directory;
        THashMap<uint128, TEntry> Entries;
    };
}
