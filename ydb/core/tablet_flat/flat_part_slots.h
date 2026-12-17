#pragma once

#include "flat_page_iface.h"

namespace NKikimr {
namespace NTable {

    /**
     * Placement of descriptor, data and index pages, stored in TLayout of each part
     */
    struct TPartLayout {
        // A dedicated descriptor occupies slot 0 ahead of the data collections.
        bool SeparateDescriptorCollection = false;

        // True selects the descriptor, false selects the leading group's data collection.
        bool KeyIndexInDescriptor = false;
        bool GroupIndexesInDescriptor = false;

        // In-memory compatibility state for pre-33 parts: indexes outside a separate
        // descriptor use their own group's data collection. Not stored in TLayout.
        bool LegacyGroupIndexPlacement = false;

        bool operator==(const TPartLayout&) const = default;
    };

    /**
     * Maps kinds of part pages to page collections (slots) of the part
     *
     * Shared by the part, its writer and its loader, which needs it before the part is created
     */
    class TPartSlots {
    public:
        explicit TPartSlots(ui32 groupsCount, TPartLayout layout = { }) noexcept
            : GroupsCount(groupsCount)
            , Layout(layout)
        { }

        const TPartLayout& GetLayout() const noexcept
        {
            return Layout;
        }

        /**
         * Number of page collections except the outer one
         */
        ui32 SlotsCount() const noexcept
        {
            return GroupsCount + (Layout.SeparateDescriptorCollection ? 1 : 0);
        }

        /**
         * Slot with the part root (Schem2), bloom filters, frames, globs and stats pages
         */
        ui32 DescriptorSlot() const noexcept
        {
            return 0;
        }

        /**
         * Slot with data pages of the column group, historic data pages share the slot of their group
         */
        ui32 DataSlot(NPage::TGroupId groupId) const noexcept
        {
            return groupId.Index + (Layout.SeparateDescriptorCollection ? 1 : 0);
        }

        /**
         * Slot with index pages (flat or b-tree) of the column group, historic ones included
         */
        ui32 IndexSlot(NPage::TGroupId groupId) const noexcept
        {
            if (!Layout.SeparateDescriptorCollection) {
                return 0;
            }
            const bool inDescriptor = groupId.Index == 0 ? Layout.KeyIndexInDescriptor : Layout.GroupIndexesInDescriptor;
            return inDescriptor ? DescriptorSlot()
                : DataSlot(Layout.LegacyGroupIndexPlacement ? groupId : NPage::TGroupId(0));
        }

        /**
         * Column group whose settings (cache mode, stickiness) apply to the slot: the group of its data
         * pages, or the main group for a separate descriptor collection
         */
        ui32 SlotLeaderGroup(ui32 slot) const
        {
            Y_ENSURE(slot < SlotsCount(), "Page collection " << slot << " has no leader group");
            if (Layout.SeparateDescriptorCollection) {
                return slot == DescriptorSlot() ? 0 : slot - 1;
            }
            return slot;
        }

        /**
         * Slot with outer (packed) values
         */
        ui32 OuterSlot() const noexcept
        {
            return SlotsCount();
        }

    private:
        ui32 GroupsCount;
        TPartLayout Layout;
    };

}
}
