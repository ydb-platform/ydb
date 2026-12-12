SELECT * FROM `/Root/foo`
    WHERE
(`dtm64`, `id`) >= (CAST('1998-12-01' AS DateTime64), 3);
