-- Tables used by pyspark2.py (streaming sink) and batch_analysis.py.
-- Primary keys make every write idempotent, so a micro-batch that Spark
-- replays after a crash overwrites its own rows instead of duplicating them.

CREATE TABLE IF NOT EXISTS raw_emojis (
    kafka_partition INT          NOT NULL,
    kafka_offset    BIGINT       NOT NULL,
    event_id        VARCHAR(64)  NULL,
    user_id         VARCHAR(64)  NULL,
    emoji_type      VARCHAR(16)  NULL,
    timestamp       VARCHAR(40)  NULL,
    PRIMARY KEY (kafka_partition, kafka_offset)
) DEFAULT CHARSET = utf8mb4;

CREATE TABLE IF NOT EXISTS aggregated_emoji_data (
    batch_id         BIGINT      NOT NULL,
    emoji_type       VARCHAR(16) NOT NULL,
    count            INT         NOT NULL,
    normalized_count DOUBLE      NOT NULL,
    PRIMARY KEY (batch_id, emoji_type)
) DEFAULT CHARSET = utf8mb4;
