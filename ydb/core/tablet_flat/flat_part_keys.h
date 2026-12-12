#pragma once
#include "flat_page_data.h"
#include "flat_part_iface.h"
#include "flat_part_index_iter_iface.h"
#include "flat_part_slice.h"

namespace NKikimr {
namespace NTable {

    class TKeysLoader {
    public:
        explicit TKeysLoader(const TPart* part, IPages* env)
            : Part(part)
            , Env(env)
            , Index(CreateIndexIter(part, env, {}))
        {
        }

        TIntrusivePtr<TSlices> Do(TIntrusiveConstPtr<TScreen> screen)
        {
            if (!screen) {
                // Use a full screen to simplify logic below
                screen = new TScreen({ TScreen::THole(true) });
            }

            TIntrusivePtr<TSlices> run = new TSlices;

            bool ok = SeekLastRow();

            for (const auto& hole : *screen) {
                TSlice slice;

                if (ok &= SeekRow(hole.Begin)) {
                    if (GetRowId() == Max<TRowId>()) {
                        // all subsequent holes are out of range
                        break;
                    }
                    slice.FirstRowId = GetRowId();
                    slice.FirstKey = GetKey();
                    slice.FirstInclusive = true;
                }
                if (ok &= SeekRow(hole.End)) {
                    if (GetRowId() == Max<TRowId>()) {
                        // Prefer a true inclusive last key
                        if (ok &= SeekLastRow()) {
                            slice.LastRowId = GetRowId();
                            slice.LastKey = GetKey();
                            slice.LastInclusive = true;
                        }
                    } else {
                        slice.LastRowId = GetRowId();
                        slice.LastKey = GetKey();
                        slice.LastInclusive = false;
                    }
                }
                if (ok && slice.Rows() > 0) {
                    run->push_back(std::move(slice));
                }
            }

            return ok ? std::move(run) : nullptr;
        }

    private:
        TRowId GetRowId() const noexcept
        {
            return RowId;
        }

        TSerializedCellVec GetKey() const
        {
            return TSerializedCellVec(Key);
        }

        bool SeekRow(TRowId rowId)
        {
            if (RowId != rowId) {
                if (rowId == Max<TRowId>()) {
                    RowId = rowId;
                    Key = { };
                    return true;
                }

                auto ready = Index->Seek(rowId);
                if (ready == EReady::Page) {
                    return false;
                } else if (ready == EReady::Gone) {
                    // Row is out of range for this part
                    RowId = Max<TRowId>();
                    Key = { };
                    return true;
                }

                Y_ENSURE(Index->GetRowId() <= rowId, "SeekIndex invariant failure");
                if (!LoadPage()) {
                    return false;
                }
                Y_ENSURE(Page.BaseRow() == Index->GetRowId(), "Index and data are out of sync");
                auto lastRowId = Page.BaseRow() + (Page->Count - 1);
                if (lastRowId < rowId) {
                    // Row is out of range for this page
                    RowId = Max<TRowId>();
                    Key = { };
                    return true;
                }
                LoadRow(rowId);
            }
            return true;
        }

        bool SeekLastRow()
        {
            auto hasLast = Index->SeekLast();
            if (hasLast == EReady::Page) {
                return false;
            }
            Y_ENSURE(hasLast != EReady::Gone, "Unexpected failure to find the last index record");

            if (!LoadPage()) {
                return false;
            }
            Y_ENSURE(Page.BaseRow() == Index->GetRowId(), "Index and data are out of sync");
            auto lastRowId = Page.BaseRow() + (Page->Count - 1);
            LoadRow(lastRowId);
            return true;
        }

        bool LoadPage() {
            if (const auto* ref = Index->GetStoredPageRef()) {
                return LoadPage(*ref);
            }
            return LoadPage(Index->GetLocation());
        }

        bool LoadPage(const TPageRef& ref) {
            Y_ENSURE(ref.IsValid(), "Unexpected seek to an invalid page id");
            const auto* location = std::get_if<TPageLocation>(&ref);
            const TPageId pageId = location ? Max<TPageId>() : std::get<TPageId>(ref);
            const auto pageKey = location ? location->Offset : TPageOffset::FromPageIndex(pageId);
            if (CurrentPageKey != pageKey) {
                const auto* data = location ? Env->TryGetPage(Part, *location, {})
                                            : Env->TryGetPageById(Part, pageId, {});
                if (data) {
                    Y_ENSURE(Page.Set(data), "Unexpected failure to load data page");
                    CurrentPageKey = pageKey;
                } else {
                    return false;
                }
            }
            return true;
        }

        void LoadRow(TRowId rowId)
        {
            if (RowId != rowId) {
                auto it = Page->Begin() + (rowId - Page.BaseRow());
                Y_ENSURE(it, "Unexpected failure to find row on the data page");
                Key.clear();
                for (const auto& info : Part->Scheme->Groups[0].ColsKeyData) {
                    Key.push_back(it->Cell(info));
                }
                RowId = rowId;
            }
        }

    private:
        const TPart* Part;
        IPages* Env;
        TRowId RowId = Max<TRowId>();
        TPageOffset CurrentPageKey = TPageOffset::Max();
        THolder<IPartGroupIndexIter> Index;
        NPage::TDataPage Page;
        TSmallVec<TCell> Key;
    };

}
}
