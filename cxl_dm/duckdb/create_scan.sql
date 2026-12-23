SET threads=4;
SET memory_limit='2GB';
SET force_compression='uncompressed';
CREATE TABLE scan_input AS
SELECT
    (hash(i + 0) % 1000000)::BIGINT AS x0,
    (hash(i + 1) % 1000000)::BIGINT AS x1,
    (hash(i + 2) % 1000000)::BIGINT AS x2,
    (hash(i + 3) % 1000000)::BIGINT AS x3,
    (hash(i + 4) % 1000000)::BIGINT AS x4,
    (hash(i + 5) % 1000000)::BIGINT AS x5,
    (hash(i + 6) % 1000000)::BIGINT AS x6,
    (hash(i + 7) % 1000000)::BIGINT AS x7
FROM range(12000000) AS r(i);
CHECKPOINT;
