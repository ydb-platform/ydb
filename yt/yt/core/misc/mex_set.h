#pragma once

#include "public.h"

#include <map>

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

//! A simple set of non-negative integers supporting fast MEX (minimum excluded value) queries.
//! Implemented as a set of disjoint intervals. See complexities of operations below.
//! NB: Value-related methods throw on out of bounds values (negative or equal to INT_MAX).
class TMexIntSet
{
public:
    //! Inserts a value into the set. Value must be non-negative.
    //! Returns whether an insertion actually took place.
    //! Complexity: O(log N), where N is the number of disjoint intervals in the set.
    bool Insert(int value);

    //! Erases a value from the set.
    //! Returns whether an element was actually erased.
    //! Complexity: O(log N), where N is the number of disjoint intervals in the set.
    bool Erase(int value);

    //! Returns whether the set contains the value.
    //! Complexity: O(log N), where N is the number of disjoint intervals in the set.
    bool Contains(int value) const;

    //! Clears the set and resets MEX to 0.
    //! Complexity: O(N), where N is the number of disjoint intervals in the set.
    void Clear();

    //! Returns the minimum non-negative integer not contained in the set.
    //! Complexity: O(1).
    int GetMex() const;

private:
    // Maps left endpoint (inclusive) of an interval to its right endpoint (exclusive).
    std::map<int, int> Intervals_;

    static void ValidateBounds(int value);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
