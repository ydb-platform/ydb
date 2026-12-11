SELECT * FROM `/Root/foo`
    WHERE
(`dtm`, `id`) >= (CAST('1998-12-01' AS DateTime), 3);
