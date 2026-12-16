CREATE TABLE `/Root/foo` (
    id Int64 NOT NULL,
    str String,
    u_str Utf8,
    PRIMARY KEY (id),
    INDEX idx_u_str LOCAL USING bloom_ngram_filter ON (u_str)
        WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = false)
)
PARTITION BY HASH(id)
WITH (STORE = COLUMN, PARTITION_COUNT = 1);
