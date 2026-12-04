CREATE TABLE IF NOT EXISTS `pass_it_on_posts` (
    `id`           INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    `theme_id`     INT UNSIGNED NOT NULL,
    `user_id`      INT UNSIGNED NOT NULL,
    `reason`       VARCHAR(1000) DEFAULT NULL,
    -- 0 = deleted by its owner or an admin. Rows are never removed.
    `is_active`    TINYINT(1) NOT NULL DEFAULT 1,
    -- 1 = hidden by a moderator: off the feed and 404 to everyone but the owner and admins.
    `is_hidden`    TINYINT(1) NOT NULL DEFAULT 0,
    -- One live post per reader per week; deleted rows drop out of the key, so a re-post is allowed.
    `live_user_id` INT UNSIGNED AS (IF(`is_active` = 1, `user_id`, NULL)) PERSISTENT,
    `create_time`  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `update_time`  DATETIME DEFAULT NULL,
    UNIQUE KEY `uk_piop_theme_live_user` (`theme_id`, `live_user_id`),
    KEY `i_piop_theme_feed` (`theme_id`, `is_active`, `is_hidden`, `create_time`),
    KEY `i_piop_user_created` (`user_id`, `create_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
