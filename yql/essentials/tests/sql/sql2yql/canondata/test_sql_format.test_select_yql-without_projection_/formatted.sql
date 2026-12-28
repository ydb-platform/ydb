PRAGMA YqlSelect = 'force';

SELECT
    *
WITHOUT
    a
FROM (
    SELECT
        1 AS a,
        2 AS b
);

SELECT
    *
WITHOUT
    x.a
FROM (
    SELECT
        1 AS a,
        2 AS b
) AS x;

SELECT
    *
WITHOUT IF EXISTS
    d
FROM (
    SELECT
        1 AS a,
        2 AS b
) AS x;

SELECT
    *
WITHOUT IF EXISTS
    x.d
FROM (
    SELECT
        1 AS a,
        2 AS b
) AS x;

-- Unqualified join operands resolve to distinct input columns.
SELECT
    *
WITHOUT
    x.ax
FROM (
    SELECT
        1 AS ax,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS ay,
        2 AS by
) AS y
ON
    ax == ay
;

SELECT
    *
WITHOUT
    y.ay
FROM (
    SELECT
        1 AS ax,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS ay,
        2 AS by
) AS y
ON
    ax == ay
;

SELECT
    *
WITHOUT
    x.ax,
    y.ay
FROM (
    SELECT
        1 AS ax,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS ay,
        2 AS by
) AS y
ON
    ax == ay
;

-- A shared join key survives while either source still projects it.
SELECT
    *
WITHOUT
    x.a
FROM (
    SELECT
        1 AS a,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS a,
        2 AS by
) AS y
ON
    x.a == y.a
;

SELECT
    *
WITHOUT
    y.a
FROM (
    SELECT
        1 AS a,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS a,
        2 AS by
) AS y
ON
    x.a == y.a
;

SELECT
    *
WITHOUT
    x.a,
    y.a
FROM (
    SELECT
        1 AS a,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS a,
        2 AS by
) AS y
ON
    x.a == y.a
;

-- Removing every star column leaves an empty struct.
SELECT
    *
WITHOUT
    a
FROM (
    SELECT
        1 AS a
) AS x;

-- WITHOUT leaves explicit result items intact.
SELECT
    1 AS a
WITHOUT
    a
;

SELECT
    x.*
WITHOUT
    a
FROM (
    SELECT
        1 AS a,
        2 AS b
) AS x;

SELECT
    x.*
WITHOUT
    x.a
FROM (
    SELECT
        1 AS a,
        2 AS b
) AS x;

-- The exclusion can name a source column with the system prefix.
SELECT
    *
WITHOUT
    _yql_payload
FROM
    AsTable([<|_yql_payload: 1, b: 2|>])
;

SELECT
    x.*
WITHOUT
    x._yql_payload
FROM
    AsTable([<|_yql_payload: 1, b: 2|>]) AS x
;

-- Explicit references still read the input when a qualified star excludes it.
SELECT
    x.*,
    a AS unqualified,
    x.a AS qualified
WITHOUT
    x.a
FROM (
    SELECT
        1 AS a,
        2 AS b
) AS x;

-- WITHOUT can refer to a column outside the selected qualified star.
SELECT
    x.*
WITHOUT
    x.ax
FROM (
    SELECT
        1 AS ax,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS ay,
        2 AS by
) AS y
ON
    ax == ay
;

SELECT
    y.*
WITHOUT
    y.ay
FROM (
    SELECT
        1 AS ax,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS ay,
        2 AS by
) AS y
ON
    ax == ay
;

SELECT
    y.*
WITHOUT
    x.ax
FROM (
    SELECT
        1 AS ax,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS ay,
        2 AS by
) AS y
ON
    ax == ay
;

SELECT
    x.*,
    y.*
WITHOUT
    x.a
FROM (
    SELECT
        1 AS a,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS a,
        2 AS by
) AS y
ON
    x.a == y.a
;

SELECT
    x.*,
    y.*
WITHOUT
    y.a
FROM (
    SELECT
        1 AS a,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS a,
        2 AS by
) AS y
ON
    x.a == y.a
;

SELECT
    (a + 1) AS b
WITHOUT
    a
FROM (
    SELECT
        1 AS a
);

SELECT
    x.*,
    y.*
FROM (
    SELECT
        1 AS k
) AS x
JOIN (
    SELECT
        1 AS k
) AS y
ON
    x.k == y.k
;

-- Exclusion changes the result columns without changing the join predicate.
SELECT
    *
WITHOUT
    x.k
FROM (
    SELECT
        1 AS k
) AS x
JOIN (
    SELECT
        2 AS k
) AS y
ON
    x.k == y.k
;

-- The remaining right key is nullable on an unmatched left row.
SELECT
    *
WITHOUT
    x.k
FROM (
    SELECT
        1 AS k
) AS x
LEFT JOIN (
    SELECT
        2 AS k
) AS y
ON
    x.k == y.k
;

SELECT
    a
WITHOUT
    a
FROM (
    SELECT
        1 AS a
);

SELECT
    x.a
WITHOUT
    x.a
FROM (
    SELECT
        1 AS a
) AS x;

SELECT
    a AS b
WITHOUT
    b
FROM (
    SELECT
        1 AS a
);

-- IF EXISTS tolerates a missing column in a qualified star.
SELECT
    x.*
WITHOUT IF EXISTS
    x.a
FROM (
    SELECT
        1 AS b
) AS x;

SELECT
    x.*
FROM (
    SELECT
        [1, 2] AS a
) AS x
    FLATTEN BY a
;

SELECT
    x.*,
    x.item AS explicit_item
WITHOUT
    x.item
FROM (
    SELECT
        [1, 2] AS items,
        3 AS a
) AS x
    FLATTEN BY items AS item
;

-- Filtering every field leaves two equal empty rows after FLATTEN BY.
SELECT
    *
WITHOUT
    items
FROM (
    SELECT
        [1, 1] AS items
)
    FLATTEN BY items
;

-- WITHOUT sees columns produced by FLATTEN COLUMNS.
SELECT
    *
WITHOUT
    a
FROM (
    SELECT
        AsStruct(1 AS a, 2 AS b) AS s
)
    FLATTEN COLUMNS
;

-- An explicit external reference survives removal of the local star members.
SELECT
    (
        SELECT
            x.*,
            o.a AS retained
        WITHOUT
            x.a
        FROM (
            SELECT
                1 AS a
        ) AS x
    ) AS picked
FROM (
    SELECT
        7 AS a
) AS o;

-- A known external qualifier cannot remove the local column with the same name.
SELECT
    (
        SELECT
            x.*
        WITHOUT IF EXISTS
            o.a
        FROM (
            SELECT
                1 AS a
        ) AS x
        WHERE
            x.a == o.a
    ) AS picked
FROM (
    SELECT
        1 AS a
) AS o;

-- A correlated predicate reads the excluded local field and its outer namesake.
SELECT
    (
        SELECT
            *
        WITHOUT
            x.a
        FROM (
            SELECT
                1 AS a,
                7 AS b
        ) AS x
        WHERE
            x.a == o.a
    ) AS picked
FROM
    AsTable([<|a: 1|>, <|a: 2|>]) AS o
;

-- An explicitly selected outer star can exclude one of its own columns.
SELECT
    (
        SELECT
            o.*
        WITHOUT
            o.a
        FROM (
            SELECT
                1 AS dummy
        ) AS i
    ) AS picked
FROM (
    SELECT
        2 AS a,
        3 AS b
) AS o;

-- An unqualified exclusion can bind to a unique field from a selected outer star.
SELECT
    (
        SELECT
            o.*
        WITHOUT
            a
    ) AS picked
FROM (
    SELECT
        2 AS a,
        3 AS b
) AS o;

SELECT
    (
        SELECT
            o.*
        WITHOUT
            a
        FROM (
            SELECT
                1 AS dummy
        ) AS i
    ) AS picked
FROM (
    SELECT
        2 AS a,
        3 AS b
) AS o;

-- A matching local field wins even when its star is absent. Repeating the name
-- under IF EXISTS still resolves to the local field.
SELECT
    (
        SELECT
            o.*
        WITHOUT IF EXISTS
            a,
            a
        FROM (
            SELECT
                1 AS a
        ) AS i
    ) AS picked
FROM (
    SELECT
        3 AS a
) AS o;

-- Outer and local exclusions resolve independently when both stars are selected.
SELECT
    (
        SELECT
            o.*,
            i.*
        WITHOUT
            o.a,
            i.dummy
        FROM (
            SELECT
                1 AS dummy
        ) AS i
    ) AS picked
FROM
    AsTable([<|a: 2, b: 3|>, <|a: 4, b: 5|>]) AS o
;

-- The local alias owns the star when an outer source has the same alias.
SELECT
    (
        SELECT
            o.*
        WITHOUT
            o.a
        FROM (
            SELECT
                8 AS a,
                9 AS b
        ) AS o
    ) AS picked
FROM (
    SELECT
        2 AS a,
        3 AS b
) AS o;

SELECT
    x.*
FROM (
    SELECT
        1 AS a
) AS x;

-- The outer query can read the filtered result.
SELECT
    b
FROM (
    SELECT
        *
    WITHOUT
        a
    FROM (
        SELECT
            1 AS a,
            2 AS b
    )
);

SELECT
    x.*
WITHOUT
    x.ax
FROM (
    SELECT
        1 AS ax,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS ay,
        2 AS by
) AS y
ON
    x.ax == y.ay
;

SELECT
    y.*
WITHOUT
    y.ay
FROM (
    SELECT
        1 AS ax,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS ay,
        2 AS by
) AS y
ON
    x.ax == y.ay
;

SELECT
    y.*
WITHOUT
    x.ax
FROM (
    SELECT
        1 AS ax,
        2 AS bx
) AS x
JOIN (
    SELECT
        1 AS ay,
        2 AS by
) AS y
ON
    x.ax == y.ay
;

-- An outer join keeps nulls from the surviving input.
SELECT
    *
WITHOUT
    y.k
FROM (
    SELECT
        1 AS k
) AS x
RIGHT JOIN (
    SELECT
        2 AS k
) AS y
ON
    x.k == y.k
;

SELECT
    *
WITHOUT
    x.k
FROM (
    SELECT
        1 AS k
) AS x
FULL JOIN (
    SELECT
        2 AS k
) AS y
ON
    x.k == y.k
;

SELECT
    x.*,
    y.*
FROM (
    SELECT
        1 AS k
) AS x
LEFT JOIN (
    SELECT
        2 AS k
) AS y
ON
    x.k == y.k
;

SELECT
    x.*,
    y.*
WITHOUT
    x.k
FROM (
    SELECT
        1 AS k
) AS x
LEFT JOIN (
    SELECT
        2 AS k
) AS y
ON
    x.k == y.k
;

-- A grouped JOIN key can supply the value for a qualified star on the unmatched side.
SELECT
    x.*,
    z.*
FROM (
    SELECT
        1 AS k
) AS x
RIGHT JOIN (
    SELECT
        2 AS k
) AS y
ON
    x.k == y.k
CROSS JOIN (
    SELECT
        0 AS v
) AS z
GROUP BY
    x.k,
    y.k,
    z.v
;

-- The star and the explicit expression name the same UNION ALL column.
SELECT
    (
        SELECT
            9 AS b
        UNION ALL
        SELECT
            o.*
        WITHOUT
            o.a
        LIMIT 1
    ) AS picked
FROM (
    SELECT
        1 AS a,
        2 AS b
) AS o;

SELECT
    (
        SELECT
            9 AS b
        UNION ALL
        SELECT
            i.*
        WITHOUT
            i.a
        FROM (
            SELECT
                1 AS a,
                2 AS b
        ) AS i
        LIMIT 1
    ) AS picked
FROM (
    SELECT
        0 AS z
) AS o;

-- ORDER BY binds to the field selected by either kind of star.
SELECT
    (
        SELECT
            i.*
        WITHOUT
            i.a
        FROM
            AsTable([<|a: 1, b: 3|>, <|a: 2, b: 2|>]) AS i
        ORDER BY
            i.b
        LIMIT 1
    ) AS qualified,
    (
        SELECT
            *
        WITHOUT
            a
        FROM
            AsTable([<|a: 1, b: 3|>, <|a: 2, b: 2|>]) AS i
        ORDER BY
            i.b
        LIMIT 1
    ) AS bare
FROM (
    SELECT
        0 AS z
) AS o;

-- An empty qualified star still enables JOIN-key coalescing.
SELECT
    x.*,
    z.*
FROM (
    SELECT
        1 AS k
) AS x
RIGHT JOIN (
    SELECT
        2 AS k
) AS y
ON
    x.k == y.k
CROSS JOIN
    AsTable([<|_yql_hidden: 0|>]) AS z
;

SELECT
    *
WITHOUT
    y.k
FROM (
    SELECT
        1 AS k
) AS x
JOIN (
    SELECT
        1 AS k
) AS y
ON
    x.k == y.k
JOIN (
    SELECT
        1 AS k
) AS z
ON
    y.k == z.k
;

-- A single source resolves the exclusion by column name.
SELECT
    *
WITHOUT
    y.a
FROM (
    SELECT
        1 AS a,
        2 AS b
) AS x;

SELECT
    x.*
WITHOUT IF EXISTS
    y.a
FROM (
    SELECT
        1 AS a
) AS x;

-- The unordered struct sources do not define an input column order.
PRAGMA OrderedColumns;

-- The bare-star key uses the widened FULL JOIN type with and without exclusions.
SELECT
    *
WITHOUT
    y.b
FROM (
    SELECT
        1 AS k,
        10 AS a
) AS x
FULL JOIN (
    SELECT
        CAST(2 AS Int64) AS k,
        20 AS b
) AS y
ON
    x.k == y.k
;

SELECT
    *
FROM (
    SELECT
        1 AS k,
        10 AS a
) AS x
FULL JOIN (
    SELECT
        CAST(2 AS Int64) AS k,
        20 AS b
) AS y
ON
    x.k == y.k
;

SELECT
    x.*,
    y.*
FROM
    AsTable([<|z: 1|>]) AS x
CROSS JOIN
    AsTable([<|a: 2|>]) AS y
;

-- The surviving bare-star key keeps its original logical position.
SELECT
    *
WITHOUT
    x.k
FROM (
    SELECT
        1 AS k,
        2 AS a
) AS x
JOIN (
    SELECT
        1 AS k
) AS y
ON
    x.k == y.k
;

-- Bare stars apply the same order rule to shared non-key names.
SELECT
    *
WITHOUT
    x.a
FROM (
    SELECT
        1 AS a,
        2 AS b
) AS x
CROSS JOIN (
    SELECT
        3 AS a
) AS y;

-- Qualified stars retain their selected source positions.
SELECT
    x.*,
    y.*
WITHOUT
    x.k
FROM (
    SELECT
        1 AS k,
        2 AS a
) AS x
JOIN (
    SELECT
        1 AS k
) AS y
ON
    x.k == y.k
;

-- The two surviving coalesced keys retain the positions assigned by the left source.
SELECT
    *
WITHOUT
    x.k,
    y.k2
FROM (
    SELECT
        1 AS k,
        10 AS a,
        2 AS k2
) AS x
FULL JOIN (
    SELECT
        2 AS k2,
        20 AS b,
        1 AS k
) AS y
ON
    x.k == y.k AND x.k2 == y.k2
;

-- An absent IF EXISTS target leaves a nonleading coalesced key in place.
SELECT
    *
WITHOUT IF EXISTS
    x.missing
FROM (
    SELECT
        10 AS a,
        1 AS k
) AS x
JOIN (
    SELECT
        1 AS k,
        20 AS b
) AS y
ON
    x.k == y.k
;
