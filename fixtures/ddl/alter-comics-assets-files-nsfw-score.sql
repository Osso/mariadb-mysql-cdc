ALTER TABLE `comics_assets_files`
    ADD COLUMN `nsfw_score` decimal(5,4) unsigned DEFAULT NULL
        COMMENT 'Page NSFW scanner explicit probability 0-1; NULL not scanned or scanned before scores were stored'
        AFTER `nsfw_verdict`,
    ALGORITHM=INSTANT
