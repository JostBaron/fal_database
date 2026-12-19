#
# One row per file or folder. Folder identifiers end with "/".
#
# Identifiers are only unique per storage. The binary collation makes them case-sensitive
# on MySQL/MariaDB, like the driver claims to be. It is set on the column because TYPO3 13 and
# 14 lose the collation of the table; other DBMS ignore it and compare case-sensitively anyway.
#
CREATE TABLE tx_jbaron_faldatabase_entry (
    storage int(11) DEFAULT '0' NOT NULL,
    entry_id varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT '' NOT NULL,

    data longblob,

    PRIMARY KEY (storage, entry_id)
);
