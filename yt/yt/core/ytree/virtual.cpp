#include "virtual.h"
#include "ephemeral_attribute_owner.h"
#include "fluent.h"
#include "node_detail.h"
#include "ypath_client.h"
#include "ypath_detail.h"
#include "ypath_service.h"

#include <yt/yt/core/yson/tokenizer.h>
#include <yt/yt/core/yson/writer.h>
#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/ypath/tokenizer.h>

#include <util/generic/hash.h>

namespace NYT::NYTree {

using namespace NRpc;
using namespace NYson;
using namespace NYTree;
using namespace NYPath;
using namespace NConcurrency;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

using TAsyncYsonWriterPtr = TIntrusivePtr<TAsyncYsonWriter>;

namespace {

std::vector<std::pair<i64, i64>> SplitIntoBatches(i64 count, i64 batchSize)
{
    YT_VERIFY(batchSize >= 1);

    std::vector<std::pair<i64, i64>> result;
    result.reserve((count + batchSize - 1) / batchSize);
    i64 start = 0;
    while (start < count) {
        result.emplace_back(start, std::min(start + batchSize, count));
        start += batchSize;
    }
    return result;
}

template <class TWriteItems>
void ExecuteBatchRead(
    std::optional<TVirtualCompositeNodeReadOffloadParams> offloadParams,
    const TAsyncYsonWriterPtr& writer,
    EYsonType ysonFragmentType,
    i64 keyCount,
    const TWriteItems& writeItems)
{
    if (offloadParams) {
        auto batchIndexRanges = SplitIntoBatches(keyCount, offloadParams->BatchSize);

        std::vector<TAsyncYsonWriterPtr> batchWriters;
        batchWriters.reserve(batchIndexRanges.size());

        std::vector<TFuture<void>> batchFutures;
        batchFutures.reserve(batchIndexRanges.size());

        for (int index = 0; index < std::ssize(batchIndexRanges); ++index) {
            auto batchWriter = New<TAsyncYsonWriter>(ysonFragmentType);
            batchWriters.push_back(batchWriter);
            auto batchFuture = BIND([
                writeItems,
                createReadOffloadGuard = offloadParams->CreateReadOffloadGuard,
                batchWriter,
                batchIndexRange = batchIndexRanges[index]
            ] {
                auto guard = createReadOffloadGuard
                    ? createReadOffloadGuard()
                    : nullptr;
                writeItems(batchIndexRange, batchWriter);
            })
                .AsyncVia(offloadParams->OffloadInvoker)
                .Run();
            batchFutures.push_back(std::move(batchFuture));
        }

        // NB: Must wait for all futures to become set to ensure all lambdas above have finished accessing the state.
        auto resultsFuture = AllSet(std::move(batchFutures));
        WaitUntilSet(resultsFuture.AsVoid(), {.Strategy = offloadParams->WaitForStrategy});
        auto results = resultsFuture.GetOrCrash().ValueOrThrow();
        for (const auto& result : results) {
            result.ThrowOnError();
        }
        for (const auto& batchWriter : batchWriters) {
            writer->OnRaw(batchWriter->Finish());
        }
    } else {
        writeItems(std::pair(0, keyCount), writer);
    }
}

template <class TContext>
void ReplyFromAsyncYsonWriter(
    const TAsyncYsonWriterPtr& writer,
    const TIntrusivePtr<TContext>& context)
{
    BIND([=] {
        return writer->Finish();
    })
        .AsyncVia(NRpc::TDispatcher::Get()->GetHeavyInvoker())
        .Run()
        .Subscribe(BIND([=] (const TErrorOr<TYsonString>& resultOrError) {
            if (resultOrError.IsOK()) {
                auto* response = &context->Response();
                response->set_value(ToProto(resultOrError.Value()));
                context->Reply();
            } else {
                context->Reply(resultOrError);
            }
        }));
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TVirtualMapBase::TVirtualMapBase(INodePtr owningNode)
    : OwningNode_(std::move(owningNode))
{ }

std::optional<TVirtualCompositeNodeReadOffloadParams> TVirtualMapBase::GetReadOffloadParams() const
{
    return {};
}

bool TVirtualMapBase::DoInvoke(const IYPathServiceContextPtr& context)
{
    DISPATCH_YPATH_SERVICE_METHOD(Get);
    DISPATCH_YPATH_SERVICE_METHOD(List);
    DISPATCH_YPATH_SERVICE_METHOD(Exists);
    DISPATCH_YPATH_SERVICE_METHOD(Remove);
    return TSupportsAttributes::DoInvoke(context);
}

IYPathService::TResolveResult TVirtualMapBase::ResolveRecursive(
    const TYPath& path,
    const IYPathServiceContextPtr& context)
{
    NYPath::TTokenizer tokenizer(path);
    tokenizer.Advance();
    tokenizer.Expect(NYPath::ETokenType::Literal);
    auto key = tokenizer.GetLiteralValue();
    auto service = FindItemService(key);
    if (!service) {
        const auto& method = context->GetMethod();
        if (method == "Exists" || method == "Remove") {
            return TResolveResultHere{"/" + path};
        }
        // TODO(babenko): improve diagnostics
        ThrowNoSuchChildKey(key);
    }

    return TResolveResultThere{std::move(service), TYPath(tokenizer.GetSuffix())};
}

void TVirtualMapBase::GetSelf(
    TReqGet* request,
    TRspGet* /*response*/,
    const TCtxGetPtr& context)
{
    YT_VERIFY(!NYson::TTokenizer(GetRequestTargetYPath(context->RequestHeader())).ParseNext());

    auto attributeFilter = request->has_attributes()
        ? NYT::FromProto<TAttributeFilter>(request->attributes())
        : TAttributeFilter();

    i64 limit = request->has_limit()
        ? request->limit()
        : DefaultVirtualChildLimit;

    context->AnnotateRequest()
        .With("AttributeFilter", attributeFilter)
        .With("Limit", limit);

    if (limit < 0) {
        THROW_ERROR_EXCEPTION("Limit is negative")
            .With("limit", limit);
    }

    auto keys = GetKeys(limit);
    i64 size = GetSize();

    auto writer = New<TAsyncYsonWriter>();

    // NB: We do not want empty attributes (<>) to appear in the result in order to comply
    // with current behaviour for some paths (like //sys/scheduler/orchid/scheduler/operations).
    if (std::ssize(keys) != size || OwningNode_) {
        writer->OnBeginAttributes();
        if (std::ssize(keys) != size) {
            writer->OnKeyedItem("incomplete");
            writer->OnBooleanScalar(true);
        }
        if (OwningNode_) {
            OwningNode_->WriteAttributesFragment(writer.Get(), attributeFilter, /*stable*/ false);
        }
        writer->OnEndAttributes();
    }

    writer->OnBeginMap();

    ExecuteBatchRead(
        GetReadOffloadParams(),
        writer,
        EYsonType::MapFragment,
        std::ssize(keys),
        [&] (std::pair<i64, i64> keyIndexRange, const TAsyncYsonWriterPtr& writer) {
            if (attributeFilter && !attributeFilter.IsEmpty()) {
                for (i64 index = keyIndexRange.first; index < keyIndexRange.second; ++index) {
                    const auto& key = keys[index];
                    if (auto service = FindItemService(key)) {
                        writer->OnKeyedItem(key);
                        if (Opaque_) {
                            service->WriteAttributes(writer.Get(), attributeFilter, /*stable*/ false);
                            writer->OnEntity();
                        } else {
                            auto asyncResult = AsyncYPathGet(service, TYPath(), attributeFilter);
                            writer->OnRaw(asyncResult);
                        }
                    }
                }
            } else {
                for (i64 index = keyIndexRange.first; index < keyIndexRange.second; ++index) {
                    const auto& key = keys[index];
                    if (Opaque_) {
                        writer->OnKeyedItem(key);
                        writer->OnEntity();
                    } else {
                        if (auto service = FindItemService(key)) {
                            writer->OnKeyedItem(key);
                            auto asyncResult = AsyncYPathGet(service, TYPath());
                            writer->OnRaw(asyncResult);
                        }
                    }
                }
            }
        });

    writer->OnEndMap();

    ReplyFromAsyncYsonWriter(std::move(writer), context);
}

void TVirtualMapBase::ListSelf(
    TReqList* request,
    TRspList* /*response*/,
    const TCtxListPtr& context)
{
    auto attributeFilter = request->has_attributes()
        ? FromProto<TAttributeFilter>(request->attributes())
        : TAttributeFilter();

    i64 limit = request->has_limit()
        ? request->limit()
        : DefaultVirtualChildLimit;

    context->AnnotateRequest()
        .With("AttributeFilter", attributeFilter)
        .With("Limit", limit);

    if (limit < 0) {
        THROW_ERROR_EXCEPTION("Limit is negative")
            .With("limit", limit);
    }

    auto keys = GetKeys(limit);
    i64 size = GetSize();

    auto writer = New<TAsyncYsonWriter>();

    if (std::ssize(keys) != size) {
        writer->OnBeginAttributes();
        writer->OnKeyedItem("incomplete");
        writer->OnBooleanScalar(true);
        writer->OnEndAttributes();
    }

    writer->OnBeginList();

    ExecuteBatchRead(
        GetReadOffloadParams(),
        writer,
        EYsonType::MapFragment,
        std::ssize(keys),
        [&] (auto keyIndexRange, const TAsyncYsonWriterPtr& writer) {
            if (attributeFilter && !attributeFilter.IsEmpty()) {
                for (i64 index = keyIndexRange.first; index < keyIndexRange.second; ++index) {
                    const auto& key = keys[index];
                    if (auto service = FindItemService(key)) {
                        writer->OnListItem();
                        service->WriteAttributes(writer.Get(), attributeFilter, /*stable*/ false);
                        writer->OnStringScalar(key);
                    }
                }
            } else {
                for (i64 index = keyIndexRange.first; index < keyIndexRange.second; ++index) {
                    const auto& key = keys[index];
                    writer->OnListItem();
                    writer->OnStringScalar(key);
                }
            }
        });

    writer->OnEndList();

    ReplyFromAsyncYsonWriter(std::move(writer), context);
}

void TVirtualMapBase::RemoveRecursive(
    const TYPath& path,
    TReqRemove* request,
    TRspRemove* /*response*/,
    const TSupportsRemove::TCtxRemovePtr& context)
{
    context->AnnotateRequest();

    NYPath::TTokenizer tokenizer(path);
    tokenizer.Advance();
    tokenizer.Expect(NYPath::ETokenType::Literal);
    if (request->force()) {
        context->Reply();
    } else {
        // TODO(babenko): improve diagnostics
        ThrowNoSuchChildKey(tokenizer.GetLiteralValue());
    }
}

void TVirtualMapBase::ListSystemAttributes(std::vector<TAttributeDescriptor>* descriptors)
{
    descriptors->push_back(CountInternedAttribute);
}

const THashSet<TInternedAttributeKey>& TVirtualMapBase::GetBuiltinAttributeKeys()
{
    return BuiltinAttributeKeysCache_.GetBuiltinAttributeKeys(this);
}

bool TVirtualMapBase::GetBuiltinAttribute(TInternedAttributeKey key, IYsonConsumer* consumer)
{
    switch (key) {
        case CountInternedAttribute:
            BuildYsonFluently(consumer)
                .Value(GetSize());
            return true;
        default:
            return false;
    }
}

TFuture<TYsonString> TVirtualMapBase::GetBuiltinAttributeAsync(TInternedAttributeKey /*key*/)
{
    return std::nullopt;
}

ISystemAttributeProvider* TVirtualMapBase::GetBuiltinAttributeProvider()
{
    return this;
}

bool TVirtualMapBase::SetBuiltinAttribute(TInternedAttributeKey /*key*/, const TYsonString& /*value*/, bool /*force*/)
{
    return false;
}

bool TVirtualMapBase::RemoveBuiltinAttribute(TInternedAttributeKey /*key*/)
{
    return false;
}

////////////////////////////////////////////////////////////////////////////////

class TVirtualEntityNode
    : public TNodeBase
    , public TSupportsAttributes
    , public IEntityNode
    , public TEphemeralAttributeOwner
{
public:
    YTREE_NODE_TYPE_OVERRIDES(Entity)

public:
    explicit TVirtualEntityNode(IYPathServicePtr underlyingService)
        : UnderlyingService_(std::move(underlyingService))
    { }

    std::unique_ptr<ITransactionalNodeFactory> CreateFactory() const override
    {
        YT_ASSERT(Parent_);
        return Parent_->CreateFactory();
    }

    ICompositeNodePtr GetParent() const override
    {
        return Parent_;
    }

    void SetParent(const ICompositeNodePtr& parent) override
    {
        Parent_ = parent.Get();
    }

    TResolveResult Resolve(
        const TYPath& path,
        const IYPathServiceContextPtr& /*context*/) override
    {
        // TODO(babenko): handle ugly face
        return TResolveResultThere{UnderlyingService_, path};
    }

    void DoWriteAttributesFragment(
        IAsyncYsonConsumer* /*consumer*/,
        const TAttributeFilter& /*attributeFilter*/,
        bool /*stable*/) override
    { }

    bool ShouldHideAttributes() override
    {
        return UnderlyingService_->ShouldHideAttributes();
    }

private:
    const IYPathServicePtr UnderlyingService_;

    ICompositeNode* Parent_ = nullptr;

    // TSupportsAttributes members

    const IAttributeDictionary& CustomAttributes() const override
    {
        return Attributes();
    }

    IAttributeDictionary* MutableCustomAttributesOrNull() override
    {
        return MutableAttributes();
    }
};

INodePtr CreateVirtualNode(IYPathServicePtr service)
{
    return New<TVirtualEntityNode>(service);
}

////////////////////////////////////////////////////////////////////////////////

std::optional<TVirtualCompositeNodeReadOffloadParams> TVirtualListBase::GetReadOffloadParams() const
{
    return {};
}

bool TVirtualListBase::DoInvoke(const IYPathServiceContextPtr& context)
{
    DISPATCH_YPATH_SERVICE_METHOD(Get);
    DISPATCH_YPATH_SERVICE_METHOD(Exists);
    return TSupportsAttributes::DoInvoke(context);
}

IYPathService::TResolveResult TVirtualListBase::ResolveRecursive(
    const TYPath& path,
    const IYPathServiceContextPtr& context)
{
    TTokenizerWithoutDecoding tokenizer(path);
    tokenizer.Advance();
    tokenizer.Expect(NYPath::ETokenType::Literal);
    int index = ParseListIndex(tokenizer.GetToken());
    int originalIndex = index;
    if (index < 0) {
        index += GetSize();
    }
    IYPathServicePtr service = nullptr;
    if (index >= 0 && index < GetSize()) {
        service = FindItemService(index);
    }
    if (!service) {
        if (context->GetMethod() == "Exists") {
            return TResolveResultHere{path};
        }
        THROW_ERROR_EXCEPTION("Node has no child with index %v", originalIndex);
    }

    return TResolveResultThere{std::move(service), TYPath(tokenizer.GetSuffix())};
}

void TVirtualListBase::GetSelf(
    TReqGet* request,
    TRspGet* /*response*/,
    const TCtxGetPtr& context)
{
    YT_VERIFY(!NYson::TTokenizer(GetRequestTargetYPath(context->RequestHeader())).ParseNext());

    auto attributeFilter = request->has_attributes()
        ? FromProto<TAttributeFilter>(request->attributes())
        : TAttributeFilter();

    i64 limit = request->has_limit()
        ? request->limit()
        : DefaultVirtualChildLimit;

    context->AnnotateRequest()
        .With("AttributeFilter", attributeFilter)
        .With("Limit", limit);

    i64 size = GetSize();

    auto writer = New<TAsyncYsonWriter>();

    // NB: We do not want empty attributes (<>) to appear in the result in order to comply
    // with current behaviour for some paths (like //sys/scheduler/orchid/scheduler/operations).
    if (limit < size) {
        writer->OnBeginAttributes();
        writer->OnKeyedItem("incomplete");
        writer->OnBooleanScalar(true);
        writer->OnEndAttributes();
    }

    i64 count = std::min(size, limit);

    writer->OnBeginList();

    ExecuteBatchRead(
        GetReadOffloadParams(),
        writer,
        EYsonType::ListFragment,
        count,
        [&] (std::pair<i64, i64> keyIndexRange, const TAsyncYsonWriterPtr& writer) {
            if (attributeFilter) {
                for (i64 index = keyIndexRange.first; index < keyIndexRange.second; ++index) {
                    writer->OnListItem();
                    if (auto service = FindItemService(index)) {
                        service->WriteAttributes(writer.Get(), attributeFilter, false);
                        if (Opaque_) {
                            writer->OnEntity();
                        } else {
                            auto asyncResult = AsyncYPathGet(service, TYPath());
                            writer->OnRaw(asyncResult);
                        }
                    } else {
                        writer->OnEntity();
                    }
                }
            } else {
                for (i64 index = keyIndexRange.first; index < keyIndexRange.second; ++index) {
                    writer->OnListItem();
                    if (Opaque_) {
                        writer->OnEntity();
                    } else {
                        if (auto service = FindItemService(index)) {
                            auto asyncResult = AsyncYPathGet(service, TYPath());
                            writer->OnRaw(asyncResult);
                        } else {
                            writer->OnEntity();
                        }
                    }
                }
            }
        });

    writer->OnEndList();

    ReplyFromAsyncYsonWriter(std::move(writer), context);
}

void TVirtualListBase::ListSystemAttributes(std::vector<TAttributeDescriptor>* descriptors)
{
    descriptors->push_back(CountInternedAttribute);
}

const THashSet<TInternedAttributeKey>& TVirtualListBase::GetBuiltinAttributeKeys()
{
    return BuiltinAttributeKeysCache_.GetBuiltinAttributeKeys(this);
}

bool TVirtualListBase::GetBuiltinAttribute(TInternedAttributeKey key, IYsonConsumer* consumer)
{
    switch (key) {
        case CountInternedAttribute:
            BuildYsonFluently(consumer)
                .Value(GetSize());
            return true;
        default:
            return false;
    }
}

TFuture<TYsonString> TVirtualListBase::GetBuiltinAttributeAsync(TInternedAttributeKey /*key*/)
{
    return std::nullopt;
}

ISystemAttributeProvider* TVirtualListBase::GetBuiltinAttributeProvider()
{
    return this;
}

bool TVirtualListBase::SetBuiltinAttribute(TInternedAttributeKey /*key*/, const TYsonString& /*value*/, bool /*force*/)
{
    return false;
}

bool TVirtualListBase::RemoveBuiltinAttribute(TInternedAttributeKey /*key*/)
{
    return false;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYTree
