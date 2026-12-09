CREATE TABLE IF NOT EXISTS `kg_facet_terms` (
  `id` INT UNSIGNED NOT NULL AUTO_INCREMENT,
  `facet_type` VARCHAR(16) NOT NULL,
  `value` VARCHAR(64) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_facet_term` (`facet_type`, `value`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci
