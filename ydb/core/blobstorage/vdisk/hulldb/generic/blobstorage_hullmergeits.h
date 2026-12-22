#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/blobstorage_hulldefs.h>

namespace NKikimr {

    template <class TSubsIterator, class TDbIterator>
    TString MergeIteratorWithWholeDbDefaultCrashReport(const TString &logPrefix, const TSubsIterator &subsIt, const TDbIterator &dbIt) {
        TStringStream str;
        str << logPrefix << "SubsIt:  ";
        if (subsIt.Valid())
            str << subsIt.GetCurKey().ToString();
        else
            str << "not_valid";

        str << " dbIt: ";
        if (dbIt.Valid())
            str << dbIt.GetCurKey().ToString();
        else
            str << "not_valid";

        // in case of error dump database for exploration
        str << "\n";
        dbIt.DumpAll(str);
        str << "\n";

        return str.Str();
    }

    ////////////////////////////////////////////////////////////////////////////
    // MergeIteratorWithWholeDb
    template <class TRecordMerger, class TSubsetMerger = TRecordMerger, class TSubsIterator, class TDbIterator,
              class TDoMerge, class TCrash>
    void MergeIteratorWithWholeDb(const TBlobStorageGroupType &gtype, TSubsIterator &subsIt,
                                  TDbIterator &dbIt, TDoMerge &doMerge, TCrash &crashReport, ui32 skipBeforeSeek = 6) {
        TSubsetMerger subsMerger(gtype);
        TRecordMerger dbMerger(gtype);

        bool first = true;
        while (subsIt.Valid()) {
            const auto key = subsIt.GetCurKey();
            if (first) {
                dbIt.Seek(key);
                first = false;
            } else {
                for (ui32 i = 0; i < skipBeforeSeek && dbIt.Valid() && dbIt.GetCurKey() < key; ++i) {
                    dbIt.Next();
                }
                if (dbIt.Valid() && dbIt.GetCurKey() < key) {
                    dbIt.Seek(key);
                }
            }
            Y_ABORT_UNLESS(dbIt.Valid() && dbIt.GetCurKey() == key, "%s", crashReport(subsIt, dbIt).data());

            subsIt.PutToMergerAndAdvance(&subsMerger);
            dbIt.PutToMergerAndAdvance(&dbMerger);
            subsMerger.Finish();
            dbMerger.Finish();
            doMerge(key, subsMerger, dbMerger);
            subsMerger.Clear();
            dbMerger.Clear();
        }
    }

} // NKikimr
