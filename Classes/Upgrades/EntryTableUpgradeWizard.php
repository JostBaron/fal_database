<?php

declare(strict_types=1);

namespace Jbaron\FalDatabase\Upgrades;

use Doctrine\DBAL\Platforms\AbstractMySQLPlatform;
use Doctrine\DBAL\Platforms\PostgreSQLPlatform;
use Doctrine\DBAL\Schema\Name\UnqualifiedName;
use Doctrine\DBAL\Schema\PrimaryKeyConstraint;
use Doctrine\DBAL\Schema\Table;
use TYPO3\CMS\Core\Database\Connection;
use TYPO3\CMS\Core\Database\ConnectionPool;
use TYPO3\CMS\Core\Utility\GeneralUtility;
use TYPO3\CMS\Install\Attribute\UpgradeWizard;
use TYPO3\CMS\Install\Updates\UpgradeWizardInterface;

/**
 * Migrates tx_jbaron_faldatabase_entry from the old schema, where entry_id alone was
 * the primary key, to (storage, entry_id), and makes identifiers case-sensitive on
 * MySQL/MariaDB.
 *
 * The database analyzer can't do this alone: on PostgreSQL it adds the new primary key
 * without dropping the old one, which fails.
 * So this wizard has no "database up to date" prerequisite and works on the old table.
 *
 * The attribute and the interface are in EXT:install on TYPO3 13. TYPO3 14 moved them to
 * EXT:core and only keeps the old names, deprecated, until TYPO3 15.
 */
#[UpgradeWizard('falDatabaseEntryTable')]
class EntryTableUpgradeWizard implements UpgradeWizardInterface
{
    private const TABLENAME = 'tx_jbaron_faldatabase_entry';
    private const IDENTIFIER_COLUMN = 'entry_id';
    private const PRIMARY_KEY = ['storage', self::IDENTIFIER_COLUMN];
    private const OBSOLETE_INDEX = 'uniqueEntriesInFolder';
    private const MYSQL_CHARSET = 'utf8mb4';
    private const MYSQL_COLLATION = 'utf8mb4_bin';

    public function getTitle(): string
    {
        return 'FAL database driver: Make file identifiers unique per storage and case-sensitive';
    }

    public function getDescription(): string
    {
        return 'Changes the primary key of ' . self::TABLENAME . ' to (storage, entry_id), so several '
            . 'database storages can be used, and removes the obsolete index. On MySQL/MariaDB, it also '
            . 'converts the table to the binary collation, so file names differing only in case are distinct.';
    }

    public function updateNecessary(): bool
    {
        $table = $this->getTable();
        if (null === $table) {
            return false;
        }

        return $this->needsPrimaryKeyChange($table)
            || $table->hasIndex(self::OBSOLETE_INDEX)
            || $this->needsCollationChange();
    }

    public function executeUpdate(): bool
    {
        $table = $this->getTable();
        if (null === $table) {
            return true;
        }

        if ($this->needsPrimaryKeyChange($table) && null !== $table->getPrimaryKeyConstraint() && $this->isPostgreSql()) {
            // DBAL expects the constraint to be named "<table>_pkey", which it needn't be,
            // e.g. if the table was renamed.
            $this->dropPostgreSqlPrimaryKey();
            $table = $this->getTable();
        }

        $newTable = clone $table;
        if ($newTable->hasIndex(self::OBSOLETE_INDEX)) {
            $newTable->dropIndex(self::OBSOLETE_INDEX);
        }
        if ($this->needsPrimaryKeyChange($table)) {
            if (null !== $newTable->getPrimaryKeyConstraint()) {
                $newTable->dropPrimaryKey();
            }
            $newTable->addPrimaryKeyConstraint(
                PrimaryKeyConstraint::editor()->setUnquotedColumnNames(...self::PRIMARY_KEY)->create()
            );
        }

        $connection = $this->getConnection();
        $tableDiff = $connection->createSchemaManager()->createComparator()->compareTables($table, $newTable);
        if (!$tableDiff->isEmpty()) {
            foreach ($connection->getDatabasePlatform()->getAlterTableSQL($tableDiff) as $statement) {
                $connection->executeStatement($statement);
            }
        }

        if ($this->needsCollationChange()) {
            $connection->executeStatement(sprintf(
                'ALTER TABLE %s CONVERT TO CHARACTER SET %s COLLATE %s',
                $connection->quoteIdentifier(self::TABLENAME),
                self::MYSQL_CHARSET,
                self::MYSQL_COLLATION
            ));
        }

        return true;
    }

    /**
     * @return string[]
     */
    public function getPrerequisites(): array
    {
        return [];
    }

    private function needsPrimaryKeyChange(Table $table): bool
    {
        $columns = array_map(
            static fn (UnqualifiedName $column): string => strtolower($column->getIdentifier()->getValue()),
            $table->getPrimaryKeyConstraint()?->getColumnNames() ?? []
        );
        return self::PRIMARY_KEY !== $columns;
    }

    private function needsCollationChange(): bool
    {
        if (!$this->isMySql()) {
            return false;
        }

        $collation = $this->getConnection()->executeQuery(
            'SELECT COLLATION_NAME FROM information_schema.COLUMNS'
            . ' WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?',
            [self::TABLENAME, self::IDENTIFIER_COLUMN]
        )->fetchOne();

        return false !== $collation && self::MYSQL_COLLATION !== $collation;
    }

    private function getTable(): ?Table
    {
        $schemaManager = $this->getConnection()->createSchemaManager();
        if (!$schemaManager->tablesExist([self::TABLENAME])) {
            return null;
        }
        return $schemaManager->introspectTableByUnquotedName(self::TABLENAME);
    }

    private function dropPostgreSqlPrimaryKey(): void
    {
        $connection = $this->getConnection();
        $constraintName = $connection->executeQuery(
            'SELECT conname FROM pg_constraint WHERE conrelid = CAST(? AS regclass) AND contype = \'p\'',
            [self::TABLENAME]
        )->fetchOne();
        if (false === $constraintName) {
            return;
        }

        $connection->executeStatement(sprintf(
            'ALTER TABLE %s DROP CONSTRAINT %s',
            $connection->quoteIdentifier(self::TABLENAME),
            $connection->quoteIdentifier($constraintName)
        ));
    }

    private function isPostgreSql(): bool
    {
        return $this->getConnection()->getDatabasePlatform() instanceof PostgreSQLPlatform;
    }

    private function isMySql(): bool
    {
        return $this->getConnection()->getDatabasePlatform() instanceof AbstractMySQLPlatform;
    }

    private function getConnection(): Connection
    {
        return GeneralUtility::makeInstance(ConnectionPool::class)->getConnectionForTable(self::TABLENAME);
    }
}
