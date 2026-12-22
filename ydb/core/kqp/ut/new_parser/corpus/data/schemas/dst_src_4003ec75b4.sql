CREATE TABLE `/Root/dst` (
    `id` Uint64 NOT NULL,
    `v` Int64,
    PRIMARY KEY (`id`),
    INDEX `Index1` GLOBAL ON (`id`, `v`),
    INDEX `Index12` GLOBAL ON (`v`)
);

CREATE TABLE `/Root/src` (
    `id` Uint64 NOT NULL,
    `v` Int64,
    PRIMARY KEY (`id`)
);
