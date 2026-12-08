ALTER TABLE `home_feed_hot_takes`
    DROP COLUMN IF EXISTS `text_flag_placeholder_remove_me`,
    ADD COLUMN IF NOT EXISTS `spam_check` VARCHAR(16) NULL
        COMMENT 'Spam screen at post time: NULL not recorded, passed|basic|failed.' AFTER `text_flag`
