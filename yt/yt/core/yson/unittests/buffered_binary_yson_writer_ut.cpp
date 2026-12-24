#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/yson/writer.h>

#include <library/cpp/yt/string/stream.h>

#include <util/stream/buffered.h>
#include <util/stream/mem.h>

#include <util/system/filemap.h>

#include <functional>
#include <limits>
#include <random>

namespace NYT::NYson {
namespace {

////////////////////////////////////////////////////////////////////////////////

using TOperation = std::function<void(IYsonConsumer*)>;

class TGenerator
{
public:
    explicit TGenerator(int seed)
        : Rng_(seed)
    { }

    std::vector<TOperation> Generate(EYsonType type)
    {
        std::vector<TOperation> operations;

        if (type == EYsonType::Node) {
            GenerateNode(&operations, /*depth*/ 0);
        } else if (type == EYsonType::ListFragment) {
            int count = Rng_() % 20;

            for (int index = 0; index < count; ++index) {
                operations.push_back([] (IYsonConsumer* consumer) { consumer->OnListItem(); });
                GenerateNode(&operations, /*depth*/ 1);
            }
        } else {
            int count = Rng_() % 20;

            for (int index = 0; index < count; ++index) {
                auto key = GenerateString();
                operations.push_back([key] (IYsonConsumer* consumer) { consumer->OnKeyedItem(key); });
                GenerateNode(&operations, /*depth*/ 1);
            }
        }

        return operations;
    }

private:
    std::mt19937 Rng_;

    std::string GenerateString()
    {
        static const int Lengths[] = {
            0, 1, 3, 5, 15, 16, 17, 32, 33, 44, 57, 58, 63, 64, 65, 100, 447, 448, 500, 511, 512, 600, 1000, 5000,
        };
        int length = Rng_() % 3 == 0 ? Lengths[Rng_() % std::size(Lengths)] : Rng_() % 10;
        std::string result(length, 'x');

        for (auto& character : result) {
            character = static_cast<char>(Rng_());
        }

        return result;
    }

    void GenerateNode(std::vector<TOperation>* operations, int depth)
    {
        if (Rng_() % 6 == 0 && depth < 6) {
            operations->push_back([] (IYsonConsumer* consumer) { consumer->OnBeginAttributes(); });
            int count = Rng_() % 3;

            for (int index = 0; index < count; ++index) {
                auto key = GenerateString();
                operations->push_back([key] (IYsonConsumer* consumer) { consumer->OnKeyedItem(key); });
                GenerateNode(operations, depth + 1);
            }

            operations->push_back([] (IYsonConsumer* consumer) { consumer->OnEndAttributes(); });
        }

        int kind = Rng_() % (depth < 6 ? 10 : 8);
        switch (kind) {
            case 0: {
                i64 value = static_cast<i64>(Rng_() | (static_cast<ui64>(Rng_()) << 32)) >> (Rng_() % 64);
                operations->push_back([value] (IYsonConsumer* consumer) { consumer->OnInt64Scalar(value); });
                break;
            }

            case 1: {
                ui64 value = (Rng_() | (static_cast<ui64>(Rng_()) << 32)) >> (Rng_() % 64);
                operations->push_back([value] (IYsonConsumer* consumer) { consumer->OnUint64Scalar(value); });
                break;
            }

            case 2: {
                double value = Rng_() / 7.0;
                operations->push_back([value] (IYsonConsumer* consumer) { consumer->OnDoubleScalar(value); });
                break;
            }

            case 3: {
                bool value = Rng_() % 2;
                operations->push_back([value] (IYsonConsumer* consumer) { consumer->OnBooleanScalar(value); });
                break;
            }

            case 4:
                operations->push_back([] (IYsonConsumer* consumer) { consumer->OnEntity(); });
                break;

            case 5:
            case 6: {
                auto value = GenerateString();
                operations->push_back([value] (IYsonConsumer* consumer) { consumer->OnStringScalar(value); });
                break;
            }

            case 7: {
                // A raw node goes through the plain data path.
                std::string raw;
                TStdStringOutput output(raw);
                TBufferedYsonWriter writer(static_cast<IOutputStream*>(&output), EYsonFormat::Binary);
                writer.OnStringScalar(GenerateString());
                writer.Flush();
                operations->push_back([raw] (IYsonConsumer* consumer) { consumer->OnRaw(raw, EYsonType::Node); });
                break;
            }

            case 8: {
                operations->push_back([] (IYsonConsumer* consumer) { consumer->OnBeginList(); });
                int count = Rng_() % 30;

                for (int index = 0; index < count; ++index) {
                    operations->push_back([] (IYsonConsumer* consumer) { consumer->OnListItem(); });
                    GenerateNode(operations, depth + 1);
                }

                operations->push_back([] (IYsonConsumer* consumer) { consumer->OnEndList(); });
                break;
            }

            case 9: {
                operations->push_back([] (IYsonConsumer* consumer) { consumer->OnBeginMap(); });
                int count = Rng_() % 30;

                for (int index = 0; index < count; ++index) {
                    auto key = GenerateString();
                    operations->push_back([key] (IYsonConsumer* consumer) { consumer->OnKeyedItem(key); });
                    GenerateNode(operations, depth + 1);
                }

                operations->push_back([] (IYsonConsumer* consumer) { consumer->OnEndMap(); });
                break;
            }
        }
    }
};

std::string WriteReference(const std::vector<TOperation>& operations, EYsonType type)
{
    std::string result;
    TStdStringOutput output(result);
    TBufferedYsonWriter writer(static_cast<IOutputStream*>(&output), EYsonFormat::Binary, type, /*enableRaw*/ true);

    for (const auto& operation : operations) {
        operation(&writer);
    }
    writer.Flush();

    return result;
}

// |result| is the string behind |output|, if any; it must match #GetTotalWrittenSize() after each flush.
void RunWriter(
    const std::vector<TOperation>& operations,
    EYsonType type,
    IZeroCopyOutput* output,
    int flushEvery,
    const std::string* result = nullptr)
{
    TBufferedBinaryYsonWriter writer(output, type, /*enableRaw*/ true);
    int index = 0;

    for (const auto& operation : operations) {
        operation(&writer);

        if (flushEvery && ++index % flushEvery == 0) {
            writer.Flush();

            if (result) {
                ASSERT_EQ(writer.GetTotalWrittenSize(), result->size());
            }
        }
    }

    writer.Flush();
}

TEST(TBufferedBinaryYsonWriterFuzzTest, MatchesReference)
{
    for (int seed = 0; seed < 200; ++seed) {
        auto type = static_cast<EYsonType>(seed % 3);
        auto operations = TGenerator(seed).Generate(type);
        auto expected = WriteReference(operations, type);

        for (int flushEvery : {0, 1, 7}) {
            {
                std::string result;
                TStdStringOutput output(result);
                RunWriter(operations, type, &output, flushEvery, &result);
                ASSERT_EQ(expected, result) << "seed " << seed << " flushEvery " << flushEvery;
            }

            for (int bufferSize : {1, 16, 100, 700, 4096}) {
                std::string result;
                TStdStringOutput stringOutput(result);
                {
                    TBufferedOutput output(&stringOutput, bufferSize);
                    RunWriter(operations, type, &output, flushEvery);
                    output.Finish();
                }

                ASSERT_EQ(expected, result)
                    << "seed " << seed << " buffer " << bufferSize << " flushEvery " << flushEvery;
            }

            {
                std::string result(expected.size(), '\0');
                TMemoryOutput output(result.data(), result.size());
                RunWriter(operations, type, &output, flushEvery);
                ASSERT_EQ(output.Buf(), result.data() + result.size());
                ASSERT_EQ(expected, result) << "seed " << seed << " memory, flushEvery " << flushEvery;
            }
        }

        // Without #Flush(), the destructor writes the rest.
        std::string result;
        TStdStringOutput output(result);
        {
            TBufferedBinaryYsonWriter writer(&output, type, /*enableRaw*/ true);

            for (const auto& operation : operations) {
                operation(&writer);
            }

            ASSERT_EQ(writer.GetTotalWrittenSize(), expected.size()) << "seed " << seed;
        }

        ASSERT_EQ(expected, result) << "seed " << seed << " destructor flush";
    }
}

TEST(TBufferedBinaryYsonWriterTest, DepthLimit)
{
    for (auto type : {EYsonType::Node, EYsonType::ListFragment}) {
        std::string result;
        TStdStringOutput output(result);
        TBufferedBinaryYsonWriter writer(&output, type, /*enableRaw*/ true, /*nestingLevelLimit*/ 2);

        if (type == EYsonType::ListFragment) {
            writer.OnListItem();
        }

        writer.OnBeginList();
        writer.OnListItem();
        writer.OnBeginMap();
        EXPECT_EQ(writer.GetDepth(), 2);
        EXPECT_ANY_THROW(writer.OnBeginList());
        EXPECT_EQ(writer.GetDepth(), 2);
    }
}

TEST(TBufferedBinaryYsonWriterTest, EmptyRawFragments)
{
    std::string result;
    TStdStringOutput output(result);
    TBufferedBinaryYsonWriter writer(&output);
    writer.OnRaw(TStringBuf{}, EYsonType::ListFragment);
    writer.OnRaw(TStringBuf{}, EYsonType::MapFragment);
    EXPECT_EQ(writer.GetTotalWrittenSize(), 0u);
    writer.OnEntity();
    writer.Flush();
    EXPECT_EQ(result, "#");
}

TEST(TBufferedBinaryYsonWriterTest, StringLengthLimit)
{
    // Reserve address space without touching the string's pages.
    size_t oversizedLength = static_cast<size_t>(std::numeric_limits<i32>::max()) + 1;
    TMappedAllocation allocation(oversizedLength);
    TStringBuf oversizedValue(allocation.Data(), oversizedLength);

    std::string result;
    TStdStringOutput output(result);
    TBufferedBinaryYsonWriter writer(&output, EYsonType::MapFragment);
    EXPECT_THROW_WITH_SUBSTRING(writer.OnKeyedItem(oversizedValue), "signed 32-bit limit");
    EXPECT_THROW_WITH_SUBSTRING(writer.OnStringScalar(oversizedValue), "signed 32-bit limit");
    writer.Flush();
    EXPECT_TRUE(result.empty());
}

TEST(TBufferedBinaryYsonWriterTest, UndersizedStreamKeepsWrittenPrefix)
{
    // Small tokens, so that a failing stream is filled up to its end.
    std::vector<TOperation> operations;

    for (int index = 0; index < 2000; ++index) {
        operations.push_back([] (IYsonConsumer* consumer) { consumer->OnListItem(); });
        operations.push_back([index] (IYsonConsumer* consumer) { consumer->OnInt64Scalar(index * 1000); });
    }

    auto expected = WriteReference(operations, EYsonType::ListFragment);

    for (i64 size : {i64(10), i64(600), i64(1000), std::ssize(expected) / 2, std::ssize(expected) - 1}) {
        std::string result(size, '\0');
        TMemoryOutput output(result.data(), result.size());
        {
            TBufferedBinaryYsonWriter writer(&output, EYsonType::ListFragment);
            EXPECT_ANY_THROW({
                for (const auto& operation : operations) {
                    operation(&writer);
                }

                writer.Flush();
            });
        }

        i64 written = output.Buf() - result.data();

        if (size >= 1000) {
            // The writer must neither rewind nor overwrite what reached the stream.
            EXPECT_EQ(written, size);
        }

        EXPECT_EQ(result.substr(0, written), expected.substr(0, written)) << "size " << size;
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NYson
