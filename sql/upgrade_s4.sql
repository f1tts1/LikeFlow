CREATE TABLE IF NOT EXISTS thumb_active_epoch (
    id TINYINT NOT NULL PRIMARY KEY,
    epoch CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    CHECK (id = 1)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS thumb_event_watermark (
    epoch CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    userId BIGINT NOT NULL,
    blogId BIGINT NOT NULL,
    version BIGINT NOT NULL,
    target BOOLEAN NOT NULL,
    PRIMARY KEY (epoch, userId, blogId)
) ENGINE=InnoDB;
