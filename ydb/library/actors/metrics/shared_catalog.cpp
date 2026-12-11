#include "shared_catalog.h"
#include "shared_pool.h"
#include "lines/dynamic_group_line.h"
#include <ydb/library/actors/metrics/protos/shared_schema.pb.h>

#include <util/generic/hash_set.h>
#include <util/stream/file.h>
#include <util/string/builder.h>
#include <util/system/fs.h>

namespace NActors {
    namespace {
        TString FileName(uint128 key) {
            return TStringBuilder() << key.first << '-' << key.second << ".schema";
        }

        template <class TMessage>
        void WriteLabels(TMessage* output, const TVector<TLabel>& labels) {
            for (const TLabel& label : labels) {
                auto* item = output->Add();
                item->SetName(label.Name);
                item->SetValue(label.Value);
            }
        }

        template <class TLabels>
        TVector<TLabel> ReadLabels(const TLabels& labels) {
            TVector<TLabel> result;
            result.reserve(labels.size());
            for (const auto& label : labels) {
                result.push_back({label.GetName(), label.GetValue()});
            }
            return result;
        }

        void WriteDescriptor(const TFsPath& directory, uint128 key, const TLineKey& line,
                const TDynamicGroupSchema& schema) {
            NProto::TSharedGroupSchema message;
            message.SetLineName(line.Name);
            WriteLabels(message.MutableLineLabels(), line.Labels);
            message.SetMode(static_cast<ui32>(schema.Mode));
            for (const TDynamicGroupField& field : schema.Definitions) {
                auto* item = message.AddFields();
                item->SetName(field.Name);
                item->SetType(static_cast<ui32>(field.Type));
                WriteLabels(item->MutableLabels(), field.Labels);
            }
            directory.MkDir(0700);
            TFsPath temp = directory / "pending";
            TString bytes = message.SerializeAsString();
            TFile file(temp.GetPath(), CreateAlways | WrOnly | CloseOnExec | ARUser | AWUser);
            file.Write(bytes.data(), bytes.size());
            file.Close();
            temp.RenameTo(directory / FileName(key));
        }

        std::optional<TSharedMetricCatalog::TDescriptor> ReadDescriptor(
                const TFsPath& path, uint128 key, std::span<const TLabel> commonLabels) {
            if (!path.Exists()) {
                return std::nullopt; // Older segments and compile-time frontends have no catalog.
            }
            NProto::TSharedGroupSchema message;
            if (!message.ParseFromString(TFileInput(path.GetPath()).ReadAll()) || !message.FieldsSize()
                    || message.FieldsSize() > TDynamicGroupSchema::MaxFields
                    || message.GetMode() > static_cast<ui32>(EGroupUpdateMode::OnChangePartial)) {
                return std::nullopt;
            }
            TVector<TDynamicGroupField> fields;
            for (const auto& field : message.GetFields()) {
                if (field.GetName().empty() || field.GetType() > static_cast<ui32>(EGroupValueType::Bool)) {
                    return std::nullopt;
                }
                fields.push_back({field.GetName(), ReadLabels(field.GetLabels()), static_cast<EGroupValueType>(field.GetType())});
            }
            TLineKey line{message.GetLineName(), ReadLabels(message.GetLineLabels())};
            auto schema = std::make_shared<TDynamicGroupSchema>(std::move(fields), static_cast<EGroupUpdateMode>(message.GetMode()));
            if (MetricStorageKey(line, *schema, commonLabels) != key) {
                return std::nullopt;
            }
            return TSharedMetricCatalog::TDescriptor{std::move(line), TDynamicGroupFrontend::MakeMeta({schema})};
        }
    }

    TSharedMetricCatalog::TSharedMetricCatalog(const TString& poolPath)
        : Directory(poolPath + ".schemas-v1")
    {}

    const TSharedMetricCatalog::TDescriptor* TSharedMetricCatalog::RetainRecovered(uint128 key, std::span<const TLabel> commonLabels) {
        TEntry& entry = Entries[key];
        if (entry.References == 0) {
            entry.Descriptor = ReadDescriptor(Directory / FileName(key), key, commonLabels);
        }
        ++entry.References;
        return entry.Descriptor ? &*entry.Descriptor : nullptr;
    }

    bool TSharedMetricCatalog::RetainWriter(uint128 key, const TLineKey& line, const TLineMeta& meta) {
        TEntry& entry = Entries[key];
        if (!entry.Descriptor && meta.Frontend->ReadNumericRange == &TDynamicGroupFrontend::ReadNumericRange) {
            try {
                WriteDescriptor(Directory, key, line, *static_cast<const TDynamicGroupSchema*>(meta.Frontend));
            } catch (const yexception&) {
                if (!entry.References) {
                    Entries.erase(key);
                }
                return false;
            }
            entry.Descriptor.emplace(TDescriptor{line, meta});
        }
        ++entry.References;
        return true;
    }

    void TSharedMetricCatalog::Release(uint128 key) {
        auto it = Entries.find(key);
        Y_ASSERT(it != Entries.end() && it->second.References);
        if (--it->second.References == 0) {
            if (it->second.Descriptor) {
                NFs::Remove((Directory / FileName(key)).GetPath());
            }
            Entries.erase(it);
        }
    }

    void TSharedMetricCatalog::RemoveOrphans() const {
        if (!Directory.Exists()) {
            return;
        }
        THashSet<TString> retained;
        for (const auto& [key, entry] : Entries) {
            retained.insert(FileName(key));
        }
        TVector<TString> files;
        Directory.ListNames(files);
        for (const TString& file : files) {
            if (file == "pending" || (file.EndsWith(".schema") && !retained.contains(file))) {
                (Directory / file).DeleteIfExists();
            }
        }
    }
}
