SELECT * FROM `/Root/foo`
    WHERE
(`dt32`, `id`) >= (CAST('1998-12-01' AS Date32), 3);
