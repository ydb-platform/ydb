#include "mex_set.h"

#include <library/cpp/yt/error/error.h>

#include <iterator>
#include <limits>
#include <utility>

namespace NYT {
namespace {

////////////////////////////////////////////////////////////////////////////////

template <class TMap>
auto FindAdjacentIntervals(TMap* intervals, int value)
{
    auto rightIt = intervals->upper_bound(value);
    auto leftIt = intervals->end();

    if (rightIt != intervals->begin()) {
        leftIt = std::prev(rightIt);
    }

    return std::pair(leftIt, rightIt);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

bool TMexIntSet::Insert(int value)
{
    ValidateBounds(value);

    auto [leftIt, rightIt] = FindAdjacentIntervals(&Intervals_, value);

    if (leftIt != Intervals_.end() && leftIt->second > value) {
        return false;
    }

    auto leftAdjacent = leftIt != Intervals_.end() && leftIt->second == value;
    auto rightAdjacent = rightIt != Intervals_.end() && rightIt->first == value + 1;

    if (leftAdjacent && rightAdjacent) {
        leftIt->second = rightIt->second;
        Intervals_.erase(rightIt);
    } else if (leftAdjacent) {
        ++leftIt->second;
    } else if (rightAdjacent) {
        Intervals_.emplace(value, rightIt->second);
        Intervals_.erase(rightIt);
    } else {
        Intervals_.emplace(value, value + 1);
    }

    return true;
}

bool TMexIntSet::Erase(int value)
{
    ValidateBounds(value);

    auto [leftIt, _] = FindAdjacentIntervals(&Intervals_, value);
    if (leftIt == Intervals_.end() || leftIt->second <= value) {
        return false;
    }

    if (leftIt->first == value && leftIt->second == value + 1) {
        Intervals_.erase(leftIt);
    } else if (leftIt->first == value) {
        Intervals_.emplace(value + 1, leftIt->second);
        Intervals_.erase(leftIt);
    } else if (leftIt->second == value + 1) {
        leftIt->second = value;
    } else {
        Intervals_.emplace(value + 1, leftIt->second);
        leftIt->second = value;
    }

    return true;
}

bool TMexIntSet::Contains(int value) const
{
    ValidateBounds(value);

    auto [leftIt, _] = FindAdjacentIntervals(&Intervals_, value);
    return leftIt != Intervals_.end() && leftIt->second > value;
}

void TMexIntSet::Clear()
{
    Intervals_.clear();
}

int TMexIntSet::GetMex() const
{
    auto firstIt = Intervals_.begin();
    return firstIt != Intervals_.end() && firstIt->first == 0 ? firstIt->second : 0;
}

void TMexIntSet::ValidateBounds(int value)
{
    if (value < 0 || value == std::numeric_limits<int>::max()) {
        THROW_ERROR_EXCEPTION(
            "Value %v is out of bounds for TMexIntSet, must be in the range [0, %v)",
            value,
            std::numeric_limits<int>::max());
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
