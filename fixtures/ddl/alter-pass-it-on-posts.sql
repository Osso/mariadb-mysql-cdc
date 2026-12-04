-- Apply before merging: PassItOnPostsManager reads and writes these columns on every post.
ALTER TABLE `pass_it_on_posts`
    -- 0 = clear (no reason, or the current reason passed the check), 1 = pending (not yet checked, or retried).
    -- Defaults to pending: a row written without this column is never served unchecked.
    ADD COLUMN IF NOT EXISTS `reason_status` TINYINT UNSIGNED NOT NULL DEFAULT 1 AFTER `reason`,
    -- The category of the last check that hid the post (insult, hate, violence, sexual, spam, other, refused); NULL otherwise.
    ADD COLUMN IF NOT EXISTS `reason_flag` VARCHAR(16) DEFAULT NULL AFTER `reason_status`,
    -- When the hourly sweep may next queue a pending check (a dropped job, or a failure's backoff); NULL = now.
    ADD COLUMN IF NOT EXISTS `reason_retry_time` DATETIME DEFAULT NULL AFTER `reason_flag`,
    -- Failed checks of the current reason, for the backoff; reset by a new reason.
    ADD COLUMN IF NOT EXISTS `reason_check_attempts` TINYINT UNSIGNED NOT NULL DEFAULT 0 AFTER `reason_retry_time`,
    -- The team's override: 0 = auto (the checks decide), 1 = force show (past the whitelist and reason check), 2 = force hide.
    ADD COLUMN IF NOT EXISTS `moderation` TINYINT UNSIGNED NOT NULL DEFAULT 0 AFTER `is_hidden`,
    ALGORITHM=INSTANT
