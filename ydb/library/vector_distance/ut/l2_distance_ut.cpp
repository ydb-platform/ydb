#include <ydb/library/vector_distance/l2_distance.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>

namespace NVectorDistance {

Y_UNIT_TEST_SUITE(L2DistanceDispatch) {
    Y_UNIT_TEST(FloatTailsAndUnalignedInputs) {
        TVector<float> lhs(1030);
        TVector<float> rhs(1030);
        for (size_t i = 0; i < lhs.size(); ++i) {
            lhs[i] = static_cast<float>(i % 79) / 17;
            rhs[i] = -static_cast<float>(i % 31) / 13;
        }

        const auto* left = lhs.data() + 1;
        const auto* right = rhs.data() + 2;
        for (const size_t length : {0, 1, 7, 8, 31, 32, 33, 63, 64, 65, 1024, 1027}) {
            double expected = 0;
            for (size_t i = 0; i < length; ++i) {
                const double delta = static_cast<double>(left[i]) - right[i];
                expected += delta * delta;
            }
            UNIT_ASSERT_DOUBLES_EQUAL(L2SqrDistance(left, right, length), expected, 1e-6 * (1 + expected));
        }
    }

    Y_UNIT_TEST(ByteTailsAndMaximumDimensionAreExact) {
        TVector<ui8> lhs(65538);
        TVector<ui8> rhs(65538);
        for (size_t i = 0; i < lhs.size(); ++i) {
            lhs[i] = static_cast<ui8>(i);
            rhs[i] = static_cast<ui8>(255 - i / 3);
        }

        const auto* left = lhs.data() + 1;
        const auto* right = rhs.data() + 2;
        for (const size_t length : {0, 1, 15, 16, 63, 64, 65, 255, 257, 65535, 65536}) {
            ui64 expected = 0;
            for (size_t i = 0; i < length; ++i) {
                const int delta = int(left[i]) - int(right[i]);
                expected += delta * delta;
            }
            UNIT_ASSERT_VALUES_EQUAL(L2SqrDistance(left, right, length), expected);
        }

        const TVector<ui8> maxValues(65536, 255);
        const TVector<ui8> minValues(65536, 0);
        UNIT_ASSERT_VALUES_EQUAL(L2SqrDistance(maxValues.data(), minValues.data(), maxValues.size()), 65536u * 255 * 255);
    }
}

} // namespace NVectorDistance
