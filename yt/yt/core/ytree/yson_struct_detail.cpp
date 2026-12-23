#include "yson_struct_detail.h"

#include "fluent.h"

namespace NYT::NYTree {

using namespace NYPath;

////////////////////////////////////////////////////////////////////////////////

std::optional<EUnrecognizedStrategy> GetRecursiveUnrecognizedStrategy(EUnrecognizedStrategy strategy)
{
    return strategy == EUnrecognizedStrategy::KeepRecursive || strategy == EUnrecognizedStrategy::ThrowRecursive
        ? std::make_optional(strategy)
        : std::nullopt;
}

bool ShouldKeep(EUnrecognizedStrategy strategy)
{
    return strategy == EUnrecognizedStrategy::Keep || strategy == EUnrecognizedStrategy::KeepRecursive;
}

bool ShouldThrow(EUnrecognizedStrategy strategy)
{
    return strategy == EUnrecognizedStrategy::Throw || strategy == EUnrecognizedStrategy::ThrowRecursive;
}

////////////////////////////////////////////////////////////////////////////////

TYsonStructMeta::TYsonStructMeta(const NYT::TSourceLocation& sourceLocation, const std::function<IMapNodePtr()>& defaultStructNodeGetter)
    : SourceLocation_(sourceLocation)
    , StructType_(nullptr)
    , MetaUnrecognizedStrategy_()
    , DefaultStructNodeGetter_(defaultStructNodeGetter)
{ }

void TYsonStructMeta::SetDefaultsOfInitializedStruct(TYsonStructBase* target, bool dontSetLiteMembers) const
{
    if (auto* bitmap = target->GetSetFieldsBitmap()) {
        bitmap->Initialize(ssize(Parameters_));
    }

    for (const auto& [_, parameter] : SortedParameters_) {
        parameter->SetDefaultsInitialized(target, dontSetLiteMembers);
    }

    for (const auto& preprocessor : Preprocessors_) {
        preprocessor(target);
    }
}

const THashSet<std::string>& TYsonStructMeta::GetRegisteredKeys() const
{
    return RegisteredKeys_;
}

const THashMap<std::string, IYsonStructParameterPtr>& TYsonStructMeta::GetParameterMap() const
{
    return Parameters_;
}

const std::vector<std::pair<std::string, IYsonStructParameterPtr>>& TYsonStructMeta::GetParameterSortedList() const
{
    return SortedParameters_;
}

IYsonStructParameterPtr TYsonStructMeta::GetParameter(const std::string& keyOrAlias) const
{
    auto it = Parameters_.find(keyOrAlias);
    if (it != Parameters_.end()) {
        return it->second;
    }

    for (const auto& [_, parameter] : SortedParameters_) {
        if (Count(parameter->GetAliases(), keyOrAlias) > 0) {
            return parameter;
        }
    }
    THROW_ERROR_EXCEPTION("Key or alias %Qv not found in YSON struct", keyOrAlias)
        .With("type", TypeName(GetStructType()));
}

void TYsonStructMeta::LoadParameter(TYsonStructBase* target, const std::string& key, const NYTree::INodePtr& node) const
{
    const auto& parameter = GetParameter(key);
    auto pathGetter = [&] {
        return "/" + key;
    };
    auto validate = [&] {
        parameter->PostprocessParameter(target, pathGetter);
        try {
            for (const auto& postprocessor : Postprocessors_) {
                postprocessor(target);
            }
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION(
                "Postprocess failed while loading parameter %Qv from value %Qv",
                key,
                ConvertToYsonString(node, NYson::EYsonFormat::Text))
                    .With(ex)
                    .With("struct", TypeName(GetStructType()));
        }
    };
    auto loadOptions = TLoadParameterOptions{
        .PathGetter = pathGetter,
    };

    parameter->SafeLoad(target, node, loadOptions, validate);
}

void TYsonStructMeta::PostprocessStruct(TYsonStructBase* target, const std::function<TYPath()>& pathGetter) const
{
    for (const auto& [name, parameter] : SortedParameters_) {
        parameter->PostprocessParameter(target, [&] {
            return (pathGetter ? pathGetter() : TYPath("")) + "/" + ToYPathLiteral(name);
        });
    }

    try {
        for (const auto& postprocessor : Postprocessors_) {
            postprocessor(target);
        }
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Postprocess failed at %v",
            !pathGetter ? "root" : pathGetter())
                .With(ex)
                .With("struct", TypeName(GetStructType()));
    }
}

void TYsonStructMeta::LoadStruct(
    TYsonStructBase* target,
    INodePtr node,
    const TYsonStructLoadOptions& options) const
{
    YT_VERIFY(*StructType_ == typeid(*target));
    YT_VERIFY(node);

    if (options.SetDefaults) {
        SetDefaultsOfInitializedStruct(target);
    }

    const auto& pathGetter = options.PathGetter;
    auto mapNode = node->AsMap();
    auto unrecognizedStrategy = target->InstanceUnrecognizedStrategy_.template value_or(MetaUnrecognizedStrategy_);

    auto isExternallyConsumed = [&] (const std::string& key) {
        return options.ExternallyConsumedKey && *options.ExternallyConsumedKey == key;
    };

    auto findUnconsumedChild = [&] (const std::string& key) {
        return isExternallyConsumed(key) ? INodePtr{} : mapNode->FindChild(key);
    };

    for (const auto& [name, parameter] : SortedParameters_) {
        std::string key = name;
        auto child = findUnconsumedChild(name);
        for (const auto& alias : parameter->GetAliases()) {
            auto otherChild = findUnconsumedChild(alias);
            if (child && otherChild && !AreNodesEqual(child, otherChild)) {
                THROW_ERROR_EXCEPTION("Different values for aliased parameters %Qv and %Qv", key, alias)
                    .With("struct", TypeName(GetStructType()))
                    .With("main_value", child)
                    .With("aliased_value", otherChild);
            }
            if (!child && otherChild) {
                child = otherChild;
                key = alias;
            }
        }
        auto loadOptions = TLoadParameterOptions{
            .PathGetter = [&] {
                return (pathGetter ? pathGetter() : TYPath("")) + "/" + ToYPathLiteral(key);
            },
            .RecursiveUnrecognizedRecursively = GetRecursiveUnrecognizedStrategy(unrecognizedStrategy),
        };
        parameter->Load(target, child, loadOptions);
    }

    if (unrecognizedStrategy != EUnrecognizedStrategy::Drop) {
        const auto& registeredKeys = GetRegisteredKeys();
        if (!target->LocalUnrecognized_ && ShouldKeep(unrecognizedStrategy)) {
            target->LocalUnrecognized_ = GetEphemeralNodeFactory()->CreateMap();
        }
        for (const auto& [key, child] : mapNode->GetChildren()) {
            if (!registeredKeys.contains(key) && !isExternallyConsumed(key)) {
                if (ShouldThrow(unrecognizedStrategy)) {
                    auto path = (pathGetter ? pathGetter() : TYPath(""));
                    THROW_ERROR_EXCEPTION("Unrecognized field %Qv has been encountered", path + "/" + ToYPathLiteral(key))
                        .With("struct", TypeName(GetStructType()))
                        .With("key", key)
                        .With("path", path);
                }
                target->LocalUnrecognized_->RemoveChild(key);
                YT_VERIFY(target->LocalUnrecognized_->AddChild(key, ConvertToNode(child)));
            }
        }
    }

    if (options.Postprocess) {
        PostprocessStruct(target, pathGetter);
    }
}

void TYsonStructMeta::LoadStruct(
    TYsonStructBase* target,
    NYson::TYsonPullParserCursor* cursor,
    const TYsonStructLoadOptions& options) const
{
    YT_VERIFY(*StructType_ == typeid(*target));
    YT_VERIFY(cursor);

    if (options.SetDefaults) {
        SetDefaultsOfInitializedStruct(target);
    }

    const auto& pathGetter = options.PathGetter;
    auto unrecognizedStrategy = target->InstanceUnrecognizedStrategy_.template value_or(MetaUnrecognizedStrategy_);

    auto isExternallyConsumed = [&] (TStringBuf key) {
        return options.ExternallyConsumedKey && TStringBuf(*options.ExternallyConsumedKey) == key;
    };

    auto createLoadOptions = [&] (TStringBuf key) {
        return TLoadParameterOptions{
            .PathGetter = [&pathGetter, key] {
                return (pathGetter ? pathGetter() : TYPath("")) + "/" + ToYPathLiteral(key);
            },
            .RecursiveUnrecognizedRecursively = GetRecursiveUnrecognizedStrategy(unrecognizedStrategy),
        };
    };

    i64 pendingParameterCount = SortedParameters_.size();
    TCompactBitmap foundParameters;
    foundParameters.Initialize(pendingParameterCount);

    THashMap<std::string, std::string> aliasedData;

    auto processPossibleAlias = [&] (
        const IYsonStructParameterPtr& parameter,
        TStringBuf key,
        NYson::TYsonPullParserCursor* cursor)
    {
        TStringStream ss;
        {
            NYson::TCheckedInDebugYsonTokenWriter writer(&ss);
            cursor->TransferComplexValue(&writer);
        }
        auto data = std::move(ss.Str());
        const auto& canonicalKey = parameter->GetKey();
        auto aliasedDataIt = aliasedData.find(canonicalKey);
        if (aliasedDataIt != aliasedData.end()) {
            auto firstNode = ConvertTo<INodePtr>(NYson::TYsonStringBuf(aliasedDataIt->second));
            auto secondNode = ConvertTo<INodePtr>(NYson::TYsonStringBuf(data));
            if (!AreNodesEqual(firstNode, secondNode)) {
                THROW_ERROR_EXCEPTION("Different values for aliased parameters %Qv and %Qv", canonicalKey, key)
                    .With("struct", TypeName(GetStructType()))
                    .With("main_value", firstNode)
                    .With("aliased_value", secondNode);
            }
            return;
        }
        {
            TStringInput input(data);
            NYson::TYsonPullParser parser(&input, NYson::EYsonType::Node);
            NYson::TYsonPullParserCursor newCursor(&parser);
            parameter->Load(target, &newCursor, createLoadOptions(key));
        }
        EmplaceOrCrash(aliasedData, canonicalKey, std::move(data));
    };

    auto processUnrecognized = [&] (const std::string& key, NYson::TYsonPullParserCursor* cursor) {
        if (ShouldThrow(unrecognizedStrategy)) {
            auto path = (pathGetter ? pathGetter() : TYPath(""));
            THROW_ERROR_EXCEPTION("Unrecognized field %Qv has been encountered", path + "/" + ToYPathLiteral(key))
                .With("struct", TypeName(GetStructType()))
                .With("key", key)
                .With("path", path);
        }
        if (!target->LocalUnrecognized_) {
            target->LocalUnrecognized_ = GetEphemeralNodeFactory()->CreateMap();
        }
        target->LocalUnrecognized_->RemoveChild(key);
        auto added = target->LocalUnrecognized_->AddChild(key, NYson::ExtractTo<INodePtr>(cursor));
        YT_VERIFY(added);
    };

    cursor->ParseMap([&] (NYson::TYsonPullParserCursor* cursor) {
        auto keyView = cursor->GetCurrent().UncheckedAsString();
        if (isExternallyConsumed(keyView)) {
            cursor->Next();
            cursor->SkipComplexValue();
            return;
        }
        auto it = RegisteredParametersIndexes_.find(keyView);
        if (it == RegisteredParametersIndexes_.end()) {
            if (unrecognizedStrategy == EUnrecognizedStrategy::Drop) {
                cursor->Next();
                cursor->SkipComplexValue();
            } else {
                auto key = std::string(keyView);
                cursor->Next();
                processUnrecognized(key, cursor);
            }

            return;
        }

        const auto& key = it->first;
        cursor->Next();
        i64 parameterIndex = it->second;
        auto& parameter = SortedParameters_[parameterIndex].second;
        if (parameter->GetAliases().empty()) {
            parameter->Load(target, cursor, createLoadOptions(key));
        } else {
            processPossibleAlias(parameter, key, cursor);
        }

        if (!foundParameters[parameterIndex]) {
            pendingParameterCount--;
            foundParameters.Set(parameterIndex);
        }
    });

    if (pendingParameterCount > 0) {
        for (i64 i = 0; i < std::ssize(SortedParameters_); ++i) {
            if (!foundParameters[i]) {
                const auto& [_, parameter] = SortedParameters_[i];
                parameter->Load(target, /*cursor*/ nullptr, createLoadOptions(parameter->GetKey()));
            }
        }
    }

    if (options.Postprocess) {
        PostprocessStruct(target, pathGetter);
    }
}

IMapNodePtr TYsonStructMeta::GetRecursiveUnrecognized(const TYsonStructBase* target) const
{
    // Take a copy of `LocalUnrecognized` and add parameter->GetRecursiveUnrecognized()
    // for all parameters that are TYsonStruct's themselves.
    auto result = target->LocalUnrecognized_ ? ConvertTo<IMapNodePtr>(target->LocalUnrecognized_) : GetEphemeralNodeFactory()->CreateMap();
    for (const auto& [name, parameter] : SortedParameters_) {
        auto unrecognized = parameter->GetRecursiveUnrecognized(target);
        if (unrecognized && unrecognized->AsMap()->GetChildCount() > 0) {
            result->AddChild(name, unrecognized);
        }
    }
    return result;
}

void TYsonStructMeta::RegisterParameter(std::string key, IYsonStructParameterPtr parameter)
{
    InitialOrderParameters_.emplace_back(key, parameter);
    YT_VERIFY(Parameters_.template try_emplace(std::move(key), std::move(parameter)).second, key);
}

void TYsonStructMeta::RegisterPreprocessor(std::function<void(TYsonStructBase*)> preprocessor)
{
    Preprocessors_.push_back(std::move(preprocessor));
}

void TYsonStructMeta::RegisterPostprocessor(std::function<void(TYsonStructBase*)> postprocessor)
{
    Postprocessors_.push_back(std::move(postprocessor));
}

void TYsonStructMeta::SetUnrecognizedStrategy(EUnrecognizedStrategy strategy)
{
    MetaUnrecognizedStrategy_ = strategy;
}

void TYsonStructMeta::WriteSchema(NYson::IYsonConsumer* consumer, const TYsonStructWriteSchemaOptions& options) const
{
    BuildYsonFluently(consumer)
        .BeginMap()
            .Item("type_name").Value("struct")
            .DoIf(options.AddCppTypeNames, [&] (auto fluent) {
                YT_VERIFY(StructType_);
                fluent.Item("cpp_type_name").Value(TypeName(*StructType_));
            })
            .DoIf(options.AddSourceLocation && SourceLocation_.IsValid(), [&] (auto fluent) {
                fluent.Item("source_location_file_name").Value(SourceLocation_.GetFileName());
                fluent.Item("source_location_line").Value(i64{SourceLocation_.GetLine()});
            })
            .Item("members").DoListFor(InitialOrderParameters_, [&] (auto fluent, const auto& pair) {
                const auto& [key, parameter] = pair;
                auto defaultValueGetter = [&] {
                    return DefaultStructNodeGetter_()->FindChild(key);
                };
                fluent.Item().Do([&] (auto fluent) {
                    parameter->WriteMemberSchema(fluent.GetConsumer(), defaultValueGetter, options);
                });
            })
        .EndMap();
}

void TYsonStructMeta::Traverse(const TYsonStructParameterVisitor& visitor, const NYPath::TYPath& path) const
{
    for (const auto& [name, parameter] : InitialOrderParameters_) {
        auto parameterPath = path + "/" + NYPath::ToYPathLiteral(name);
        visitor(TYsonStructTraverseContext{
            .Path = parameterPath,
            .StructType = StructType_,
            .Key = name,
            .Parameter = parameter.Get(),
        });
        parameter->TraverseParameter(visitor, parameterPath);
    }
}

void TYsonStructMeta::FinishInitialization(const std::type_info& structType)
{
    StructType_ = &structType;

    RegisteredKeys_.reserve(Parameters_.size());
    for (const auto& [name, parameter] : Parameters_) {
        RegisteredKeys_.insert(name);
        for (const auto& alias : parameter->GetAliases()) {
            RegisteredKeys_.insert(alias);
        }
    }

    SortedParameters_ = std::vector<std::pair<std::string, IYsonStructParameterPtr>>(Parameters_.begin(), Parameters_.end());
    std::sort(
        SortedParameters_.begin(),
        SortedParameters_.end(),
        [] (const auto& lhs, const auto& rhs) {
            return lhs.first < rhs.first;
        });

    for (i64 i = 0; i < std::ssize(SortedParameters_); ++i) {
        const auto& [name, parameter] = SortedParameters_[i];
        RegisteredParametersIndexes_.emplace(name, i);
        for (const auto& alias : parameter->GetAliases()) {
            RegisteredParametersIndexes_.emplace(alias, i);
        }
    }
}

bool TYsonStructMeta::CompareStructs(
    const TYsonStructBase* lhs,
    const TYsonStructBase* rhs) const
{
    YT_VERIFY(lhs->Meta_ == this);

    if (lhs == rhs) {
        return true;
    }

    if (rhs->Meta_ != lhs->Meta_) {
        return false;
    }

    // Equal Meta implies equal struct types.
    // Thus structs must be instances of the same class.
    for (const auto& [_, parameter] : SortedParameters_) {
        if (!parameter->CompareParameter(lhs, rhs)) {
            return false;
        }
    }

    return true;
}

const std::type_info& TYsonStructMeta::GetStructType() const
{
    YT_VERIFY(StructType_);
    return *StructType_;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYTree
