#pragma once

#include "defs.h"

#include <ydb/core/base/table_index.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

namespace NKikimr::NFulltext {

enum class EIndexMode {
    Invalid = 0,
    Fulltext = 1,
    JsonIndexOverJson = 2,
    JsonIndexOverJsonDocument = 3,
    FulltextQuery = 4,
};

void BuildNgrams(const TString& token, size_t lengthMin, size_t lengthMax, bool edge, TVector<TString>& ngrams);
Ydb::Table::FulltextIndexSettings::Analyzers GetAnalyzersForQuery(Ydb::Table::FulltextIndexSettings::Analyzers analyzers);

TVector<TString> Analyze(const TStringBuf text, const Ydb::Table::FulltextIndexSettings::Analyzers& settings, const std::unordered_set<wchar32>& ignoredDelimiters = {});
TVector<TString> BuildSearchTerms(const TString& query, const Ydb::Table::FulltextIndexSettings::Analyzers& settings);

bool ValidateColumnsMatches(const NProtoBuf::RepeatedPtrField<TString>& columns, const Ydb::Table::FulltextIndexSettings& settings, TString& error);
bool ValidateColumnsMatches(const TVector<TString>& columns, const Ydb::Table::FulltextIndexSettings& settings, TString& error);

bool ValidateSettings(const Ydb::Table::FulltextIndexSettings& settings, TString& error);
bool HasSuperLemmer(const Ydb::Table::FulltextIndexSettings& settings);
bool FillSetting(Ydb::Table::FulltextIndexSettings& settings, const TString& nameLower, const TString& value, TString& error);

class TDeltaWriter {
    TVector<ui8> Buf;
    ui64 MaxId = 0;
    ui64 Count = 0;
    bool WithFreq = false;
    bool Sign = false;
public:
    void Reset(bool withFreq, bool sign);
    void Add(ui64 DocId, ui32 Freq);
    ui64 GetMaxId() const;
    ui64 GetCount() const;
    TConstArrayRef<ui8> GetBuf() const;
};

class TDeltaReader {
    TConstArrayRef<ui8> Buf;
    size_t Pos = 0;
    ui64 LastId = 0;
    bool WithFreq = false;
    bool Sign = false;
    ui64 MaxId = UINT64_MAX;
    size_t SavedPos = 0;
    ui64 SavedLastId = 0;
public:
    TDeltaReader(TConstArrayRef<ui8> buf, bool withFreq, bool sign);
    bool Read(ui64& docId, ui32& freq);
    void Save();
    void Restore();
    void SetMaxId(ui64 maxId);
};

class TMultiDeltaReader {
    struct TReaderRef {
        ui64 Gen = 0;
        TDeltaReader *Reader;
        bool Added = false;
        bool Owned = false;
    };
    struct TItem {
        ui64 Gen = 0;
        ui64 DocId = 0;
        // A segment frequency is ui32. Keep the signed merge accumulator wider so a valid
        // frequency above INT32_MAX is not reinterpreted as a deletion.
        i64 Freq = 0;
        ui32 RdrId = 0;
    };
    TVector<std::unique_ptr<TDeltaReader>> OwnedReaders;
    TVector<TReaderRef> Readers;
    TVector<TItem> Items;
    TItem NextItem = { 0, 0, 0 };
    bool Started = false;
    bool WithFreq = false;
    bool Sign = false;
    bool OneLeft = false;
    // All added generations are in the legacy range -> merge by summing frequencies (the behaviour
    // of indexes written before the fixed erase/upsert order). Otherwise use gen priority.
    bool Legacy = true;
    // Whether the generation epoch feature (EnableFulltextIdempotentCompaction) is enabled. When it
    // is disabled, the reader always uses gen priority, i.e. the pre-epoch behaviour.
    bool Idempotent = false;
    static bool CompareItems(const TItem& a, const TItem& b) {
        return a.DocId > b.DocId; // min-heap
    }
    static bool CompareSigned(const TItem& a, const TItem& b) {
        return (i64)a.DocId > (i64)b.DocId; // min-heap
    }
    void Consume(ui32 rdrId, TReaderRef& rdr);
    void SelectNext();
public:
    void SetIdempotent(bool enabled) {
        Idempotent = enabled;
        Legacy = enabled;
        if (enabled) {
            for (const auto& rdr : Readers) {
                Legacy = Legacy && NTableIndex::NFulltext::IsLegacyGen(rdr.Gen);
            }
        }
    }
    void Reset(bool withFreq, bool sign);
    void Add(bool added, ui64 gen, TDeltaReader* rdr);
    void Add(bool added, ui64 gen, TConstArrayRef<ui8> buf);
    void Pop();
    void SetMaxId(ui64 maxId);
    void Start();
    void Stop();
    bool Read(ui64& docId, i64& freq);
    bool ReadPositive(ui64& docId, ui32& freq);
};

}
