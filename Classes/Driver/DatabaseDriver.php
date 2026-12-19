<?php
declare(strict_types=1);

namespace Jbaron\FalDatabase\Driver;

use Doctrine\DBAL\ConnectionException;
use Doctrine\DBAL\Driver\Exception;
use Doctrine\DBAL\ParameterType;
use Doctrine\DBAL\Query\Expression\CompositeExpression;
use Doctrine\DBAL\Result;
use Doctrine\DBAL\Types\Types;
use InvalidArgumentException;
use Psr\Http\Message\ServerRequestInterface;
use Psr\Log\LoggerInterface;
use TYPO3\CMS\Core\Cache\CacheManager;
use TYPO3\CMS\Core\Cache\Exception\NoSuchCacheException;
use TYPO3\CMS\Core\Cache\Frontend\FrontendInterface;
use TYPO3\CMS\Core\Database\Connection;
use TYPO3\CMS\Core\Database\ConnectionPool;
use TYPO3\CMS\Core\Database\Query\QueryBuilder;
use TYPO3\CMS\Core\Http\NormalizedParams;
use TYPO3\CMS\Core\Log\LogManager;
use TYPO3\CMS\Core\Resource\Capabilities;
use TYPO3\CMS\Core\Resource\Driver\AbstractHierarchicalFilesystemDriver;
use TYPO3\CMS\Core\Resource\Exception\FileOperationErrorException;
use TYPO3\CMS\Core\Resource\Exception\FolderDoesNotExistException;
use TYPO3\CMS\Core\Resource\Exception\ResourceDoesNotExistException;
use TYPO3\CMS\Core\Type\File\FileInfo;
use TYPO3\CMS\Core\Utility\GeneralUtility;
use TYPO3\CMS\Core\Utility\PathUtility;
use function array_filter;
use function array_merge;
use function basename;
use function count;
use function dirname;
use function explode;
use function file_exists;
use function file_get_contents;
use function file_put_contents;
use function filesize;
use function hash;
use function hash_algos;
use function in_array;
use function is_readable;
use function is_resource;
use function is_string;
use function is_writable;
use function ltrim;
use function pathinfo;
use function rawurlencode;
use function rename;
use function rtrim;
use function sprintf;
use function stream_get_contents;
use function strlen;
use function strpos;
use function substr;
use function sys_get_temp_dir;
use function tempnam;
use function trim;
use function unlink;
use const PATHINFO_EXTENSION;

class DatabaseDriver extends AbstractHierarchicalFilesystemDriver
{
    public const DRIVER_KEY = 'Jbaron.FalDatabase';

    public const CACHE_EXISTENCE_NAME = 'tx_jbaron_faldatabase_existencecache';

    private const ROOT_FOLDER_ID = '/';
    private const DEFAULT_FOLDER_ID = '/user_upload/';

    private const TABLENAME = 'tx_jbaron_faldatabase_entry';

    private const COLUMNNAME_ENTRY_ID = 'entry_id';
    private const COLUMNNAME_STORAGE = 'storage';
    private const COLUMNNAME_DATA = 'data';

    private const COLUMNNAMES = [
        self::COLUMNNAME_ENTRY_ID,
        self::COLUMNNAME_STORAGE,
        self::COLUMNNAME_DATA,
    ];

    private const COLUMNTYPE_ENTRY_ID = Types::STRING;
    private const COLUMNTYPE_STORAGE = Types::INTEGER;
    private const COLUMNTYPE_DATA = Types::BLOB;

    /**
     * Keyed by column name: Doctrine applies positional types in parameter order,
     * which for UPDATE and DELETE is not the column order.
     */
    private const COLUMNTYPES = [
        self::COLUMNNAME_ENTRY_ID => self::COLUMNTYPE_ENTRY_ID,
        self::COLUMNNAME_STORAGE => self::COLUMNTYPE_STORAGE,
        self::COLUMNNAME_DATA => self::COLUMNTYPE_DATA,
    ];

    /**
     * @var string[]
     */
    private array $tempfileNames = [];

    /**
     * @var Connection|null
     */
    protected ?Connection $databaseConnection = null;

    /**
     * @var LoggerInterface
     */
    protected LoggerInterface $logger;

    /**
     * Cache in which information about file existence is stored.
     *
     * @var FrontendInterface|null
     */
    protected ?FrontendInterface $entryExistenceCache = null;

    /**
     * @param array $configuration
     */
    public function __construct(array $configuration = [])
    {
        parent::__construct($configuration);

        $this->capabilities = new Capabilities(
            Capabilities::CAPABILITY_BROWSABLE
            | Capabilities::CAPABILITY_PUBLIC
            | Capabilities::CAPABILITY_WRITABLE
        );
    }

    public function __destruct()
    {
        foreach ($this->tempfileNames as $tempfileName) {
            @unlink($tempfileName);
        }
    }

    /**
     * @return FrontendInterface
     * @throws NoSuchCacheException
     */
    private function getExistenceCache(): FrontendInterface
    {
        if (null === $this->entryExistenceCache) {
            $this->entryExistenceCache = GeneralUtility::makeInstance(CacheManager::class)
                ->getCache(self::CACHE_EXISTENCE_NAME);
        }
        return $this->entryExistenceCache;
    }

    public function isCaseSensitiveFileSystem(): bool
    {
        return true;
    }

    public function processConfiguration(): void
    {
        // Nothing to do.
    }

    public function initialize(): void
    {
        $this->logger = GeneralUtility::makeInstance(LogManager::class)->getLogger(__CLASS__);
    }

    public function mergeConfigurationCapabilities(Capabilities $capabilities): Capabilities
    {
        $this->capabilities->and($capabilities);
        return $this->capabilities;
    }

    /**
     * @return string
     * @throws NoSuchCacheException
     */
    public function getRootLevelFolder(): string
    {
        if (!$this->folderExists(self::ROOT_FOLDER_ID)) {
            $this->createRootFolder();
        }
        return self::ROOT_FOLDER_ID;
    }

    public function getDefaultFolder(): string
    {
        return self::DEFAULT_FOLDER_ID;
    }

    public function getPublicUrl(string $identifier): ?string
    {
        return sprintf(
            '%1$sindex.php?eID=fal_database_download&id=%2$s%%3A%3$s',
            $this->getSiteUrl(),
            rawurlencode((string)$this->storageUid),
            rawurlencode($identifier)
        );
    }

    /**
     * Drivers are not told the request. Without one (e.g. on the command line), the URL
     * is derived from the server variables.
     */
    private function getSiteUrl(): string
    {
        $request = $GLOBALS['TYPO3_REQUEST'] ?? null;
        $normalizedParams = $request instanceof ServerRequestInterface
            ? $request->getAttribute('normalizedParams')
            : null;
        if (!$normalizedParams instanceof NormalizedParams) {
            $normalizedParams = NormalizedParams::createFromServerParams($_SERVER);
        }
        return $normalizedParams->getSiteUrl();
    }

    /**
     * Names are stored as they are, the database has no restrictions on them.
     *
     * TYPO3 14 dropped the second parameter, which core never passed. It is only here
     * because the interface of TYPO3 13 has it.
     */
    public function sanitizeFileName(string $fileName, string $charset = ''): string
    {
        return $fileName;
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws FolderDoesNotExistException
     * @throws ConnectionException
     * @throws NoSuchCacheException
     */
    public function createFolder(string $newFolderName, string $parentFolderIdentifier = '', bool $recursive = false): string
    {
        if ('' === $parentFolderIdentifier) {
            $parentFolderIdentifier = $this->getRootLevelFolder();
        }

        if (!$this->folderExists($parentFolderIdentifier)) {
            throw new FolderDoesNotExistException(
                sprintf('Parent folder with ID "%s" does not exist', $parentFolderIdentifier),
                1578678889
            );
        }

        $pathPartsOfFolderToCreate = explode('/', $parentFolderIdentifier);
        if (!$recursive) {
            $pathPartsOfFolderToCreate[] = $newFolderName;
        } else {
            $pathPartsOfNewFoldersName = explode('/', $newFolderName);
            $pathPartsOfFolderToCreate = array_merge($pathPartsOfFolderToCreate, $pathPartsOfNewFoldersName);
        }

        $pathPartsOfFolderToCreate = array_filter(
            $pathPartsOfFolderToCreate,
            function (string $pathPart): bool
            {
                return '' !== $pathPart;
            }
        );

        $insertData = [];
        $currentFolderPath = self::ROOT_FOLDER_ID;
        foreach ($pathPartsOfFolderToCreate as $pathPart) {
            $currentFolderPath .= $pathPart . '/';
            if (!$this->folderExists($currentFolderPath)) {
                $insertData[] = [
                    self::COLUMNNAME_ENTRY_ID   => $currentFolderPath,
                    self::COLUMNNAME_STORAGE    => $this->storageUid,
                    self::COLUMNNAME_DATA       => null,
                ];
            }
        }

        if ([] !== $insertData) {
            $this->executeInTransaction(function () use ($insertData): void {
                $numberInserted = $this->getDatabaseConnection()->bulkInsert(
                    self::TABLENAME,
                    $insertData,
                    self::COLUMNNAMES,
                    static::getColumnTypes()
                );
                if (count($insertData) !== $numberInserted) {
                    throw new FileOperationErrorException(
                        'Could not insert at least one folder entry.',
                        1578678583
                    );
                }
            });
        }

        foreach ($insertData as $insertDatum) {
            $this->setExistenceCacheEntry($insertDatum[self::COLUMNNAME_ENTRY_ID], true);
        }

        return $currentFolderPath;
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws FolderDoesNotExistException
     * @throws ConnectionException
     * @throws Exception
     * @throws NoSuchCacheException
     */
    public function renameFolder(string $folderIdentifier, string $newName): array
    {
        $targetFolderIdentifier = rtrim(dirname($folderIdentifier), '/') . '/';
        return $this->moveFolderWithinStorage($folderIdentifier, $targetFolderIdentifier, $newName);
    }

    /**
     * {@inheritDoc}
     *
     * @throws FolderDoesNotExistException
     * @throws ConnectionException|Exception
     * @throws NoSuchCacheException
     */
    public function deleteFolder(string $folderIdentifier, bool $deleteRecursively = false): bool
    {
        if (!$this->folderExists($folderIdentifier)) {
            throw new FolderDoesNotExistException(
                sprintf('Folder with identifier "%s" does not exist.', $folderIdentifier),
                1578231639
            );
        }

        $entryIdentifiersToDelete = $this->getSubEntryIdentifiers($folderIdentifier, true);
        // The folder itself is always among them.
        if (!$deleteRecursively && count($entryIdentifiersToDelete) > 1) {
            return false;
        }

        $this->executeInTransaction(function () use ($entryIdentifiersToDelete): void {
            foreach (array_chunk($entryIdentifiersToDelete, 500) as $chunk) {
                $queryBuilder = $this->getDatabaseConnection()->createQueryBuilder();
                $queryBuilder
                    ->delete(self::TABLENAME)
                    ->where(
                        $queryBuilder->expr()->eq(
                            self::COLUMNNAME_STORAGE,
                            $queryBuilder->createNamedParameter($this->storageUid, ParameterType::INTEGER)
                        ),
                        $queryBuilder->expr()->in(
                            self::COLUMNNAME_ENTRY_ID,
                            $queryBuilder->createNamedParameter($chunk, Connection::PARAM_STR_ARRAY)
                        )
                    )
                    ->executeStatement();
            }
        });

        foreach ($entryIdentifiersToDelete as $entryIdentifierToDelete) {
            $this->setExistenceCacheEntry($entryIdentifierToDelete, false);
        }

        return true;
    }

    /**
     * @param $fileIdentifier
     * @return bool
     * @throws NoSuchCacheException
     */
    public function fileExists(string $fileIdentifier): bool
    {
        if (!$this->isFileIdentifier($fileIdentifier)) {
            return false;
        }

        return $this->doesItemWithIdentifierExist($fileIdentifier);
    }

    /**
     * @param $folderIdentifier
     * @return bool
     * @throws NoSuchCacheException
     */
    public function folderExists(string $folderIdentifier): bool
    {
        if (!$this->isFolderIdentifier($folderIdentifier)) {
            $folderIdentifier .= '/';
        }
        return $this->doesItemWithIdentifierExist($folderIdentifier);
    }

    public function isFolderEmpty(string $folderIdentifier): bool
    {
        return [] === $this->getSubEntryIdentifiers($folderIdentifier, false);
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws FolderDoesNotExistException
     * @throws ConnectionException
     * @throws NoSuchCacheException
     */
    public function addFile(string $localFilePath, string $targetFolderIdentifier, string $newFileName = '', bool $removeOriginal = true): string
    {
        if ('' === $newFileName) {
            $newFileName = basename($localFilePath);
        }

        if (!$this->folderExists($targetFolderIdentifier)) {
            throw new FolderDoesNotExistException(
                sprintf('Folder with ID "%s" to add file to does not exist.', $targetFolderIdentifier),
                1578465395
            );
        }

        if ($this->fileExistsInFolder($newFileName, $targetFolderIdentifier)) {
            throw new FileOperationErrorException(
                sprintf(
                    'There already is a file named "%s" in folder with ID "%s".',
                    $newFileName,
                    $targetFolderIdentifier
                ),
                1578465439
            );
        }

        $fileContents = $this->getBlobDataFromLocalFile($localFilePath);

        if ($removeOriginal && !is_writable($localFilePath)) {
            throw new FileOperationErrorException(
                sprintf(
                    'Cannot write file "%s" to remove it from the file system after adding it to the storage.',
                    $localFilePath
                ),
                1578465610
            );
        }

        $newFileId = $targetFolderIdentifier . $this->sanitizeFileName($newFileName);
        $this->executeInTransaction(function () use ($newFileId, $fileContents, $newFileName): void {
            $numberInserted = $this->getDatabaseConnection()->insert(
                self::TABLENAME,
                [
                    self::COLUMNNAME_ENTRY_ID   => $newFileId,
                    self::COLUMNNAME_STORAGE    => $this->storageUid,
                    self::COLUMNNAME_DATA       => $fileContents,
                ],
                static::getColumnTypes()
            );
            if (1 !== $numberInserted) {
                throw new FileOperationErrorException(
                    sprintf('Failed to insert new file with name "%s" into the database', $newFileName),
                    1578465756
                );
            }
        });

        // Only after the commit: if it failed, the original must still exist.
        if ($removeOriginal) {
            unlink($localFilePath);
        }

        $this->setExistenceCacheEntry($newFileId, true);

        return $newFileId;
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws ConnectionException
     * @throws NoSuchCacheException
     */
    public function createFile(string $fileName, string $parentFolderIdentifier): string
    {
        if (!$this->folderExists($parentFolderIdentifier)) {
            throw new FileOperationErrorException(
                sprintf(
                    'Parent folder with ID "%s" for creating an empty file with name "%s" does not exist',
                    $parentFolderIdentifier,
                    $fileName
                ),
                1578245907
            );
        }

        $newFileIdentifier = $parentFolderIdentifier . $this->sanitizeFileName($fileName);
        $this->executeInTransaction(function () use ($newFileIdentifier, $fileName, $parentFolderIdentifier): void {
            $result = $this->getDatabaseConnection()->insert(
                self::TABLENAME,
                [
                    self::COLUMNNAME_ENTRY_ID  => $newFileIdentifier,
                    self::COLUMNNAME_STORAGE   => $this->storageUid,
                    self::COLUMNNAME_DATA      => '',
                ],
                static::getColumnTypes()
            );
            if (1 !== $result) {
                throw new FileOperationErrorException(
                    sprintf(
                        'Could not create file with name "%s" in folder with identifier "%s"',
                        $fileName,
                        $parentFolderIdentifier
                    ),
                    1578245824
                );
            }
        });

        $this->setExistenceCacheEntry($newFileIdentifier, true);
        return $newFileIdentifier;
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws FolderDoesNotExistException
     * @throws ResourceDoesNotExistException
     * @throws ConnectionException
     * @throws Exception
     * @throws NoSuchCacheException
     */
    public function copyFileWithinStorage(string $fileIdentifier, string $targetFolderIdentifier, string $fileName): string
    {
        if (!$this->folderExists($targetFolderIdentifier)) {
            throw new FolderDoesNotExistException(
                sprintf(
                    'Target folder with ID "%s" to copy file with ID "%s" to does not exist',
                    $targetFolderIdentifier,
                    $fileIdentifier
                ),
                1578245907
            );
        }

        if ($this->fileExistsInFolder($fileName, $targetFolderIdentifier)) {
            throw new FileOperationErrorException(
                sprintf(
                    'Target folder with ID "%s" already contains an entry with name "%s".',
                    $targetFolderIdentifier,
                    $fileName
                ),
                1578247088
            );
        }

        $row = $this->getEntryRow($fileIdentifier);

        $newFileIdentifier = $targetFolderIdentifier . $this->sanitizeFileName($fileName);
        $this->executeInTransaction(function () use ($newFileIdentifier, $row, $targetFolderIdentifier): void {
            $numberInsertedRows = $this->getDatabaseConnection()->insert(
                self::TABLENAME,
                [
                    self::COLUMNNAME_ENTRY_ID  => $newFileIdentifier,
                    self::COLUMNNAME_STORAGE   => $this->storageUid,
                    self::COLUMNNAME_DATA      => $row[self::COLUMNNAME_DATA],
                ],
                static::getColumnTypes()
            );
            if (1 !== $numberInsertedRows) {
                throw new FileOperationErrorException(
                    sprintf('Could not copy file "%s".', $targetFolderIdentifier),
                    1578247389
                );
            }
        });

        $this->setExistenceCacheEntry($newFileIdentifier, true);
        return $newFileIdentifier;
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws ConnectionException
     * @throws NoSuchCacheException
     */
    public function renameFile(string $fileIdentifier, string $newName): string
    {
        $newFileIdentifier = rtrim(dirname($fileIdentifier), '/') . '/' . $this->sanitizeFileName($newName);

        return $this->moveFile($fileIdentifier, $newFileIdentifier);
    }

    /**
     * Changes the identifier of a file, i.e. renames and/or moves it.
     *
     * @return string The new identifier.
     *
     * @throws FileOperationErrorException
     * @throws ConnectionException
     * @throws NoSuchCacheException
     */
    private function moveFile(string $fileIdentifier, string $newFileIdentifier): string
    {
        if ($fileIdentifier === $newFileIdentifier) {
            return $fileIdentifier;
        }

        if ($this->fileExists($newFileIdentifier)) {
            throw new FileOperationErrorException(
                sprintf(
                    'Cannot move file with ID "%s" to "%s" because that file already exists.',
                    $fileIdentifier,
                    $newFileIdentifier
                ),
                1578681832
            );
        }

        $this->executeInTransaction(function () use ($fileIdentifier, $newFileIdentifier): void {
            $numberUpdated = $this->getDatabaseConnection()->update(
                self::TABLENAME,
                [
                    self::COLUMNNAME_ENTRY_ID   => $newFileIdentifier,
                ],
                [
                    self::COLUMNNAME_ENTRY_ID   => $fileIdentifier,
                    self::COLUMNNAME_STORAGE => $this->storageUid,
                ]
            );
            if (1 !== $numberUpdated) {
                throw new FileOperationErrorException(
                    sprintf('Failed to move file with ID "%s"', $fileIdentifier),
                    1578682088
                );
            }
        });

        $this->setExistenceCacheEntry($fileIdentifier, false);
        $this->setExistenceCacheEntry($newFileIdentifier, true);

        return $newFileIdentifier;
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws ConnectionException
     * @throws NoSuchCacheException
     */
    public function replaceFile(string $fileIdentifier, string $localFilePath): bool
    {
        if (!$this->fileExists($fileIdentifier)) {
            throw new FileOperationErrorException(
                sprintf(
                    'File with ID "%s" to replace does not exist',
                    $fileIdentifier
                ),
                1578292350
            );
        }

        $newContents = $this->getBlobDataFromLocalFile($localFilePath);

        $this->executeInTransaction(function () use ($fileIdentifier, $newContents): void {
            $this->getDatabaseConnection()->update(
                self::TABLENAME,
                [
                    self::COLUMNNAME_DATA       => $newContents,
                ],
                [
                    self::COLUMNNAME_ENTRY_ID   => $fileIdentifier,
                    self::COLUMNNAME_STORAGE => $this->storageUid,
                ],
                static::getColumnTypes()
            );
        });

        return true;
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws ConnectionException
     * @throws NoSuchCacheException
     */
    public function deleteFile(string $fileIdentifier): bool
    {
        if (!$this->fileExists($fileIdentifier)) {
            throw new FileOperationErrorException(
                sprintf(
                    'File with ID "%s" to delete does not exist',
                    $fileIdentifier
                ),
                1578292648
            );
        }

        $numberDeleted = $this->executeInTransaction(function () use ($fileIdentifier): int {
            return $this->getDatabaseConnection()->delete(
                self::TABLENAME,
                [
                    self::COLUMNNAME_ENTRY_ID => $fileIdentifier,
                    self::COLUMNNAME_STORAGE => $this->storageUid,
                ],
                static::getColumnTypes()
            );
        });

        $this->setExistenceCacheEntry($fileIdentifier, false);
        return 1 === $numberDeleted;
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws NoSuchCacheException
     */
    public function hash(string $fileIdentifier, string $hashAlgorithm): string
    {
        if (!in_array($hashAlgorithm, hash_algos(), true)) {
            throw new FileOperationErrorException(
                sprintf(
                    'Hashing file with ID "%s" failed because hash algorithm "%s" is unsupported.',
                    $fileIdentifier,
                    $hashAlgorithm
                ),
                1578292874
            );
        }

        return hash($hashAlgorithm, $this->getFileContents($fileIdentifier));
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws ConnectionException
     * @throws NoSuchCacheException
     */
    public function moveFileWithinStorage(string $fileIdentifier, string $targetFolderIdentifier, string $newFileName): string
    {
        if (!$this->folderExists($targetFolderIdentifier)) {
            throw new FolderDoesNotExistException(
                sprintf(
                    'Folder "%s" to move file "%s" to does not exist.',
                    $targetFolderIdentifier,
                    $fileIdentifier
                ),
                1794958301
            );
        }

        $newFileIdentifier = rtrim($targetFolderIdentifier, '/') . '/' . $this->sanitizeFileName($newFileName);

        return $this->moveFile($fileIdentifier, $newFileIdentifier);
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws FolderDoesNotExistException
     * @throws ConnectionException
     * @throws Exception
     * @throws NoSuchCacheException
     */
    public function moveFolderWithinStorage(string $sourceFolderIdentifier, string $targetFolderIdentifier, string $newFolderName): array
    {
        if (!$this->folderExists($sourceFolderIdentifier)) {
            throw new FolderDoesNotExistException(
                sprintf('Folder "%s" for moving does not exist.', $sourceFolderIdentifier),
                1578682477
            );
        }

        if (!$this->folderExists($targetFolderIdentifier)) {
            throw new FolderDoesNotExistException(
                sprintf(
                    'Folder "%s" for moving folder "%s" to does not exist.',
                    $targetFolderIdentifier,
                    $sourceFolderIdentifier
                ),
                1578682539
            );
        }

        $identifierMap = [];
        foreach ($this->getSubEntryIdentifiers($sourceFolderIdentifier, true) as $entryId) {
            $identifierMap[$entryId] = $targetFolderIdentifier . $this->sanitizeFileName($newFolderName) . '/'
                . substr($entryId, strlen($sourceFolderIdentifier));
        }

        $this->executeInTransaction(function () use ($identifierMap): void {
            foreach ($identifierMap as $entryId => $newEntryIdentifier) {
                $numberUpdated = $this->getDatabaseConnection()->update(
                    self::TABLENAME,
                    [
                        self::COLUMNNAME_ENTRY_ID => $newEntryIdentifier,
                    ],
                    [
                        self::COLUMNNAME_ENTRY_ID => $entryId,
                        self::COLUMNNAME_STORAGE => $this->storageUid,
                    ]
                );
                if (1 !== $numberUpdated) {
                    throw new FileOperationErrorException(
                        sprintf(
                            'Moving folder failed because entry with ID "%s" in storage %d could not be moved',
                            $entryId,
                            $this->storageUid
                        ),
                        1578679807
                    );
                }
            }
        });

        foreach ($identifierMap as $oldIdentifier => $newEntryIdentifier) {
            $this->setExistenceCacheEntry($oldIdentifier, false);
            $this->setExistenceCacheEntry($newEntryIdentifier, true);
        }

        return $identifierMap;
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws FolderDoesNotExistException
     * @throws ConnectionException
     * @throws Exception
     * @throws NoSuchCacheException
     */
    public function copyFolderWithinStorage(string $sourceFolderIdentifier, string $targetFolderIdentifier, string $newFolderName): bool
    {
        if (!$this->folderExists($sourceFolderIdentifier)) {
            throw new FolderDoesNotExistException(
                sprintf(
                    'Folder with ID "%s" to copy to folder "%s" does not exist.',
                    $sourceFolderIdentifier,
                    $targetFolderIdentifier
                ),
                1578464961
            );
        }

        if ($this->folderExistsInFolder($newFolderName, $targetFolderIdentifier)) {
            throw new FileOperationErrorException(
                sprintf(
                    'There already is a folder named "%s" in folder with ID "%s".',
                    $newFolderName,
                    $targetFolderIdentifier
                ),
                1578463693
            );
        }

        $copiedFolderIdentifier = null;
        $dataToInsert = [];
        $this->executeInTransaction(
            function () use (
                $sourceFolderIdentifier,
                $targetFolderIdentifier,
                $newFolderName,
                &$copiedFolderIdentifier,
                &$dataToInsert
            ): void {
                $copiedFolderIdentifier = $this->createFolder($newFolderName, $targetFolderIdentifier);

                $queryBuilder = $this->getDatabaseConnection()->createQueryBuilder();
                $executedStatement = $queryBuilder
                    ->select(self::COLUMNNAME_ENTRY_ID, self::COLUMNNAME_DATA)
                    ->from(self::TABLENAME)
                    ->where($this->getConditionForAllSubEntries($queryBuilder, $sourceFolderIdentifier))
                    ->executeQuery();

                while (false !== ($row = $executedStatement->fetchAssociative())) {
                    $oldIdentifier = $row[self::COLUMNNAME_ENTRY_ID];
                    if (!$this->isWithinFolder($oldIdentifier, $sourceFolderIdentifier)) {
                        continue;
                    }
                    $dataToInsert[] = [
                        self::COLUMNNAME_ENTRY_ID   => $copiedFolderIdentifier
                            . substr($oldIdentifier, strlen($sourceFolderIdentifier)),
                        self::COLUMNNAME_STORAGE    => $this->storageUid,
                        self::COLUMNNAME_DATA       => $row[self::COLUMNNAME_DATA],
                    ];
                }

                // An empty folder has nothing to copy but the folder itself, created above.
                $numberInserted = [] === $dataToInsert ? 0 : $this->getDatabaseConnection()->bulkInsert(
                    self::TABLENAME,
                    $dataToInsert,
                    self::COLUMNNAMES,
                    static::getColumnTypes()
                );
                if (count($dataToInsert) !== $numberInserted) {
                    throw new FileOperationErrorException(
                        sprintf('Could not copy all entries of folder "%s".', $sourceFolderIdentifier),
                        1794958302
                    );
                }
            }
        );

        $this->setExistenceCacheEntry($copiedFolderIdentifier, true);
        foreach ($dataToInsert as $item) {
            $this->setExistenceCacheEntry($item[self::COLUMNNAME_ENTRY_ID], true);
        }

        return true;
    }

    /**
     * Runs database writes in a transaction: commits if the callback succeeds, rolls
     * back and rethrows if it throws.
     *
     * Only for the writes: validate input before, so that expected failures (folder
     * missing, name taken, ...) don't roll back. Within a transaction of the caller,
     * this is a savepoint, so a rollback leaves the caller's own writes alone.
     *
     * @template T
     * @param callable(): T $writes
     * @return T
     */
    private function executeInTransaction(callable $writes)
    {
        $connection = $this->getDatabaseConnection();
        $connection->beginTransaction();
        try {
            $result = $writes();
            $connection->commit();
            return $result;
        } catch (\Throwable $throwable) {
            $connection->rollBack();
            throw $throwable;
        }
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws NoSuchCacheException
     */
    public function getFileContents(string $fileIdentifier): string
    {
        if (!$this->fileExists($fileIdentifier)) {
            throw new FileOperationErrorException(
                sprintf(
                    'File with ID "%s" to get contents for does not exist',
                    $fileIdentifier
                ),
                1578293805
            );
        }

        /** @var Result $statement */
        $statement = $this->getDatabaseConnection()->select(
            [
                self::COLUMNNAME_DATA
            ],
            self::TABLENAME,
            [
                self::COLUMNNAME_ENTRY_ID => $fileIdentifier,
                self::COLUMNNAME_STORAGE => $this->storageUid,
            ]
        );
        $result = $statement->fetchOne();
        $statement->free();

        if (is_resource($result)) {
            $result = stream_get_contents($result);
        }
        if (!is_string($result)) {
            // E.g. deleted since the check above.
            throw new FileOperationErrorException(
                sprintf('Could not read the contents of the file with ID "%s".', $fileIdentifier),
                1797680000
            );
        }

        return $result;
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws NoSuchCacheException
     */
    public function setFileContents(string $fileIdentifier, string $contents): int
    {
        if (!$this->fileExists($fileIdentifier)) {
            throw new FileOperationErrorException(
                sprintf(
                    'File with ID "%s" to get contents for does not exist',
                    $fileIdentifier
                ),
                1578293805
            );
        }

        // Not checking the number of changed rows: MySQL doesn't count rows whose
        // contents are unchanged. A failed update throws.
        $this->getDatabaseConnection()->update(
            self::TABLENAME,
            [
                self::COLUMNNAME_DATA => $contents,
            ],
            [
                self::COLUMNNAME_ENTRY_ID => $fileIdentifier,
                self::COLUMNNAME_STORAGE => $this->storageUid,
            ],
            static::getColumnTypes()
        );

        return strlen($contents);
    }

    /**
     * @param $fileName
     * @param $folderIdentifier
     * @return bool
     * @throws NoSuchCacheException
     */
    public function fileExistsInFolder(string $fileName, string $folderIdentifier): bool
    {
        $fileIdentifier = $folderIdentifier . $this->sanitizeFileName($fileName);
        return $this->doesItemWithIdentifierExist($fileIdentifier);
    }

    /**
     * @param $folderName
     * @param $folderIdentifier
     * @return bool
     * @throws NoSuchCacheException
     */
    public function folderExistsInFolder(string $folderName, string $folderIdentifier): bool
    {
        $queriedFolderIdentifier = $folderIdentifier . $this->sanitizeFileName($folderName) . '/';
        return $this->doesItemWithIdentifierExist($queriedFolderIdentifier);
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws NoSuchCacheException
     */
    public function getFileForLocalProcessing(string $fileIdentifier, bool $writable = true): string
    {
        $fileContents = $this->getFileContents($fileIdentifier);
        $temporaryFileName = $this->getTemporaryFileName($fileIdentifier);
        $result = file_put_contents($temporaryFileName, $fileContents);
        if (false === $result) {
            $this->logger->error(
                'Failed to write file to local file for processing.',
                [
                    'temporaryFileName' => $temporaryFileName,
                ]
            );
            throw new FileOperationErrorException(
                'Failed to write file to local file for processing.',
                1643140786
            );
        }

        $this->logger->debug(
            'Got file for local processing',
            [
                'file' => $fileIdentifier,
                'tempPath' => $temporaryFileName,
                'downloadedSize' => filesize($temporaryFileName),
            ]
        );

        return $temporaryFileName;
    }

    public function getPermissions(string $identifier): array
    {
        return [
            'r' => true,
            'w' => true,
        ];
    }

    /**
     * {@inheritDoc}
     *
     * @throws FileOperationErrorException
     * @throws NoSuchCacheException
     */
    public function dumpFileContents(string $identifier): void
    {
        echo $this->getFileContents($identifier);
    }

    public function isWithin(string $folderIdentifier, string $identifier): bool
    {
        $folderIdentifier = $this->canonicalizeAndCheckFolderIdentifier($folderIdentifier);

        return $this->isWithinFolder($identifier, $folderIdentifier);
    }

    /**
     * {@inheritDoc}
     *
     * @throws ResourceDoesNotExistException
     * @throws FileOperationErrorException
     * @throws Exception
     * @throws NoSuchCacheException
     */
    public function getFileInfoByIdentifier(string $fileIdentifier, array $propertiesToExtract = []): array
    {
        $fileInfo = $this->extractFileInformation($fileIdentifier, $propertiesToExtract);
        $this->logger->debug(
            'File info',
            [
                'file' => $fileIdentifier,
                'info' => $fileInfo,
                'requestedProperties' => $propertiesToExtract,
            ]
        );
        return $fileInfo;
    }

    public function getFolderInfoByIdentifier(string $folderIdentifier): array
    {
        $folderInfo = [
            'identifier' => $folderIdentifier,
            'name' => basename($folderIdentifier),
            'storage' => $this->storageUid
        ];

        $this->logger->debug('Folder info', ['folderId' => $folderIdentifier, 'info' => $folderInfo]);

        return $folderInfo;
    }

    public function getFileInFolder(string $fileName, string $folderIdentifier): string
    {
        return $folderIdentifier . $this->sanitizeFileName($fileName);
    }

    /**
     * {@inheritDoc}
     *
     * @throws FolderDoesNotExistException
     * @throws Exception
     * @throws NoSuchCacheException
     */
    public function getFilesInFolder(
        string $folderIdentifier,
        int $start = 0,
        int $numberOfItems = 0,
        bool $recursive = false,
        array $filenameFilterCallbacks = [],
        string $sort = '',
        bool $sortRev = false
    ): array {
        return $this->getFolderEntries(
            $folderIdentifier,
            true,
            $start,
            $numberOfItems,
            $recursive,
            $filenameFilterCallbacks,
            $sort,
            $sortRev
        );
    }

    public function getFolderInFolder(string $folderName, string $folderIdentifier): string
    {
        return $folderIdentifier . $this->sanitizeFileName($folderName);
    }

    /**
     * {@inheritDoc}
     *
     * @throws FolderDoesNotExistException
     * @throws Exception
     * @throws NoSuchCacheException
     */
    public function getFoldersInFolder(
        string $folderIdentifier,
        int $start = 0,
        int $numberOfItems = 0,
        bool $recursive = false,
        array $folderNameFilterCallbacks = [],
        string $sort = '',
        bool $sortRev = false
    ): array {
        return $this->getFolderEntries(
            $folderIdentifier,
            false,
            $start,
            $numberOfItems,
            $recursive,
            $folderNameFilterCallbacks,
            $sort,
            $sortRev
        );
    }

    /**
     * {@inheritDoc}
     *
     * @throws FolderDoesNotExistException
     * @throws Exception
     * @throws NoSuchCacheException
     */
    public function countFilesInFolder(string $folderIdentifier, bool $recursive = false, array $filenameFilterCallbacks = []): int
    {
        return count(
            $this->getFilesInFolder(
                $folderIdentifier,
                0,
                0,
                $recursive,
                $filenameFilterCallbacks
            )
        );
    }

    /**
     * {@inheritDoc}
     *
     * @throws FolderDoesNotExistException
     * @throws Exception
     * @throws NoSuchCacheException
     */
    public function countFoldersInFolder(string $folderIdentifier, bool $recursive = false, array $folderNameFilterCallbacks = []): int
    {
        return count(
            $this->getFoldersInFolder(
                $folderIdentifier,
                0,
                0,
                $recursive,
                $folderNameFilterCallbacks
            )
        );
    }

    /**
     * @param string $identifier
     * @return bool
     * @throws NoSuchCacheException
     */
    private function doesItemWithIdentifierExist(string $identifier): bool
    {
        if ('' === $identifier) {
            return true;
        }

        $identifier = '/' . ltrim($identifier, '/');

        // Inside a transaction, the cache may not reflect what the transaction changed.
        if (!$this->isInTransaction() && $this->hasExistenceCacheEntry($identifier)) {
            return $this->getExistenceCacheEntry($identifier);
        }

        $numberEntries = $this->getDatabaseConnection()->count(
            '*',
            self::TABLENAME,
            [
                self::COLUMNNAME_ENTRY_ID     => $identifier,
                self::COLUMNNAME_STORAGE      => $this->storageUid,
            ]
        );

        $itemExists = $numberEntries > 0;
        $this->setExistenceCacheEntry($identifier, $itemExists);
        return $itemExists;
    }

    /**
     * @param string $itemIdentifier
     * @param bool $exists
     * @return void
     * @throws NoSuchCacheException
     */
    private function setExistenceCacheEntry(string $itemIdentifier, bool $exists): void
    {
        if ($this->isInTransaction()) {
            // The change may still be rolled back, and the cache is not necessarily
            // transactional (e.g. Redis). Drop the entry instead, so the next lookup
            // outside the transaction caches the committed state.
            $this->getExistenceCache()->remove($this->getCacheKey($itemIdentifier));
            return;
        }
        $this->getExistenceCache()->set($this->getCacheKey($itemIdentifier), $exists);
    }

    /**
     * Whether a transaction is open. The driver calls this after committing its own
     * transaction, so an open one belongs to a caller and may still be rolled back.
     */
    private function isInTransaction(): bool
    {
        return $this->getDatabaseConnection()->isTransactionActive();
    }

    /**
     * @param string $itemIdentifier
     * @return bool
     * @throws NoSuchCacheException
     */
    private function hasExistenceCacheEntry(string $itemIdentifier): bool
    {
        return $this->getExistenceCache()->has($this->getCacheKey($itemIdentifier));
    }

    /**
     * @param string $itemIdentifier
     * @return bool
     * @throws NoSuchCacheException
     */
    private function getExistenceCacheEntry(string $itemIdentifier): bool
    {
        return $this->getExistenceCache()->get($this->getCacheKey($itemIdentifier));
    }

    private function getCacheKey(string $itemIdentifier): string
    {
        return hash('sha256', $this->storageUid . ':' . $itemIdentifier);
    }

    private function createRootFolder()
    {
        $this->getDatabaseConnection()->insert(
            self::TABLENAME,
            [
                self::COLUMNNAME_ENTRY_ID   => self::ROOT_FOLDER_ID,
                self::COLUMNNAME_STORAGE    => $this->storageUid,
                self::COLUMNNAME_DATA       => null,
            ],
            static::getColumnTypes()
        );
        $this->setExistenceCacheEntry(self::ROOT_FOLDER_ID, true);
    }

    /**
     * @throws ResourceDoesNotExistException
     * @throws Exception
     */
    private function getEntryRow(string $entryIdentifier): array
    {
        $result = $this->getDatabaseConnection()->select(
            self::COLUMNNAMES,
            self::TABLENAME,
            [
                self::COLUMNNAME_ENTRY_ID => $entryIdentifier,
                self::COLUMNNAME_STORAGE => $this->storageUid,
            ]
        );

        $row = $result->fetchAssociative();
        $result->free();
        if (false === $row) {
            throw new ResourceDoesNotExistException(
                sprintf('There is no resource with ID "%s".', $entryIdentifier),
                1578665811
            );
        }
        return $row;
    }

    private static function getColumnTypes(): array
    {
        return static::COLUMNTYPES;
    }

    /**
     * @throws FileOperationErrorException
     */
    private function getBlobDataFromLocalFile(string $localFilePath): string
    {
        $contents = is_readable($localFilePath) ? file_get_contents($localFilePath) : false;
        if (false === $contents) {
            throw new FileOperationErrorException(
                sprintf('Cannot read local file "%s".', $localFilePath),
                1794957459
            );
        }

        return $contents;
    }

    /**
     * Extracts information about a file from the filesystem.
     *
     * @param string $identifier
     * @param string[] $propertiesToExtract array of properties which should be returned, if empty all will be extracted
     *
     * @return array
     *
     * @throws ResourceDoesNotExistException
     * @throws FileOperationErrorException
     * @throws Exception
     * @throws NoSuchCacheException
     */
    private function extractFileInformation(string $identifier, array $propertiesToExtract = []): array
    {
        if (empty($propertiesToExtract)) {
            $propertiesToExtract = [
                'size', 'mimetype', 'name', 'extension', 'identifier', 'identifier_hash', 'storage', 'folder_hash'
            ];
        }
        $fileRow = $this->getEntryRow($identifier);

        $fileInformation = [];
        foreach ($propertiesToExtract as $property) {
            $fileInformation[$property] = $this->getSpecificFileInformation($fileRow, $property);
        }
        $this->logger->debug(
            'Got file information',
            [
                'entryId' => $fileRow[self::COLUMNNAME_ENTRY_ID],
                'fileInformation' => $fileInformation,
            ]
        );
        return $fileInformation;
    }

    /**
     * Extracts a specific FileInformation from the FileSystems.
     *
     * @param array $fileRow
     * @param string $property
     *
     * @return bool|int|string
     *
     * @throws FileOperationErrorException
     * @throws NoSuchCacheException
     */
    private function getSpecificFileInformation(array $fileRow, string $property)
    {
        switch ($property) {
            case 'size':
                return strlen($fileRow[self::COLUMNNAME_DATA]);
            case 'name':
                return basename($fileRow[self::COLUMNNAME_ENTRY_ID]);
            case 'extension':
                return PathUtility::pathinfo($fileRow[self::COLUMNNAME_ENTRY_ID], PATHINFO_EXTENSION);
            case 'mimetype':
                $localFilePath = $this->getFileForLocalProcessing($fileRow[self::COLUMNNAME_ENTRY_ID]);
                /** @var FileInfo $fileInfo */
                $fileInfo = GeneralUtility::makeInstance(FileInfo::class, $localFilePath);
                $mimeType = (string)$fileInfo->getMimeType();
                $fileInfo = null;
                unlink($localFilePath);
                return $mimeType;
            case 'identifier':
                return $fileRow[self::COLUMNNAME_ENTRY_ID];
            case 'storage':
                return $this->storageUid;
            case 'identifier_hash':
                return $this->hashIdentifier($fileRow[self::COLUMNNAME_ENTRY_ID]);
            case 'folder_hash':
                $folderIdentifier = rtrim(dirname($fileRow[self::COLUMNNAME_ENTRY_ID])) . '/';
                return $this->hashIdentifier($folderIdentifier);
            default:
                throw new InvalidArgumentException(
                    sprintf('The information "%s" is not available for files from the database storage.', $property),
                    1578378410
                );
        }
    }

    /**
     * @throws FolderDoesNotExistException
     * @throws Exception
     * @throws NoSuchCacheException
     */
    /**
     * Lists the files or the folders in a folder. Filtering, sorting and pagination
     * happen in PHP, in this order, as only the result of the filters can be paginated.
     * Sorting works like in the LocalDriver: natural and case-insensitive by name, or
     * by extension for "fileext". Other sort fields fall back to the name.
     *
     * @return string[] Identifiers, keyed by identifier.
     */
    private function getFolderEntries(
        $folderIdentifier,
        bool $files,
        $start = 0,
        $numberOfItems = 0,
        $recursive = false,
        array $nameFilterCallbacks = [],
        $sort = '',
        $sortRev = false
    ): array {
        if (!$this->folderExists($folderIdentifier)) {
            throw new FolderDoesNotExistException(
                sprintf('Folder with ID "%s" to get entries for does not exist.', $folderIdentifier),
                1578463218
            );
        }

        $entries = [];
        foreach ($this->getSubEntryIdentifiers($folderIdentifier, false) as $entryId) {
            if ($files !== $this->isFileIdentifier($entryId)) {
                continue;
            }

            // Skip entries which are in subfolders if entries should not be fetched recursively
            $identifierPartAfterFolderId = substr($entryId, strlen($folderIdentifier));
            $isDirectChildOfFolder = false === strpos(rtrim($identifierPartAfterFolderId, '/'), '/');
            if (!$recursive && !$isDirectChildOfFolder) {
                continue;
            }

            $entryFolderIdentifier = rtrim(dirname($entryId), '/') . '/';
            $entryName = trim(basename($entryId), '/');
            foreach ($nameFilterCallbacks as $nameFilterCallback) {
                if (-1 === $nameFilterCallback($entryName, $entryId, $entryFolderIdentifier, [], $this)) {
                    continue 2;
                }
            }

            $sortingKey = 'fileext' === $sort ? pathinfo($entryName, PATHINFO_EXTENSION) : $entryName;
            $entries[] = ['sortingKey' => $sortingKey, 'identifier' => $entryId];
        }

        usort(
            $entries,
            static function (array $a, array $b): int {
                return strnatcasecmp($a['sortingKey'], $b['sortingKey'])
                    ?: strcmp($a['identifier'], $b['identifier']);
            }
        );
        if ($sortRev) {
            $entries = array_reverse($entries);
        }

        $entries = array_slice($entries, max(0, (int)$start), $numberOfItems > 0 ? (int)$numberOfItems : null);
        $identifiers = array_column($entries, 'identifier');

        return array_combine($identifiers, $identifiers) ?: [];
    }

    private function isFileIdentifier(string $identifier): bool
    {
        return '/' !== substr($identifier, -1);
    }

    private function isFolderIdentifier(string $identifier): bool
    {
        return '/' === substr($identifier, -1);
    }

    /**
     * Narrows a query down to the entries of a folder. NOT exact: TYPO3 compares
     * case-insensitively on PostgreSQL (ILIKE), and so does MySQL's default collation.
     * Filter the results with isWithinFolder().
     */
    private function getConditionForAllSubEntries(
        QueryBuilder $queryBuilder,
        string $folderIdentifier,
        bool $includeFolder = false
    ): CompositeExpression {
        $expression = $queryBuilder->expr()->and(
            $queryBuilder->expr()->eq(
                self::COLUMNNAME_STORAGE,
                $queryBuilder->createNamedParameter($this->storageUid, ParameterType::INTEGER)
            ),
            $queryBuilder->expr()->like(
                self::COLUMNNAME_ENTRY_ID,
                $queryBuilder->expr()->literal($queryBuilder->escapeLikeWildcards($folderIdentifier) . '%')
            )
        );
        if (!$includeFolder) {
            $expression = $queryBuilder->expr()->and(
                $expression,
                $queryBuilder->expr()->neq(
                    self::COLUMNNAME_ENTRY_ID,
                    $queryBuilder->expr()->literal($folderIdentifier)
                )
            );
        }

        return $expression;
    }

    /**
     * Exact, case-sensitive check whether an entry is the folder itself or inside it.
     */
    private function isWithinFolder(string $entryIdentifier, string $folderIdentifier): bool
    {
        return 0 === strncmp($entryIdentifier, $folderIdentifier, strlen($folderIdentifier));
    }

    /**
     * @return string[] Identifiers of all entries below the folder, at any depth.
     */
    private function getSubEntryIdentifiers(string $folderIdentifier, bool $includeFolder): array
    {
        $queryBuilder = $this->getDatabaseConnection()->createQueryBuilder();
        $candidates = $queryBuilder
            ->select(self::COLUMNNAME_ENTRY_ID)
            ->from(self::TABLENAME)
            ->where($this->getConditionForAllSubEntries($queryBuilder, $folderIdentifier, $includeFolder))
            ->executeQuery()
            ->fetchFirstColumn();

        return array_values(array_filter(
            $candidates,
            function (string $entryIdentifier) use ($folderIdentifier, $includeFolder): bool {
                return $this->isWithinFolder($entryIdentifier, $folderIdentifier)
                    && ($includeFolder || $entryIdentifier !== $folderIdentifier);
            }
        ));
    }

    /**
     * Creates a new temporary file and returns the path to it. Adds it to the list of files to be
     * deleted when the driver is destructed.
     *
     * @param string $fileIdentifier
     *
     * @return string
     *
     * @throws FileOperationErrorException
     */
    private function getTemporaryFileName(string $fileIdentifier): string
    {
        $temporaryFileName = tempnam(sys_get_temp_dir(), 'typo3_fal_database');
        if (false === $temporaryFileName) {
            throw new FileOperationErrorException(
                'Could not create temporary file in database FAL driver.',
                1580127165
            );
        }

        // Add file extension, otherwise the file will not be processed because the extension
        // is not in the list of whitelisted extensions.
        $newTemporaryFilename = $temporaryFileName . '.' . pathinfo($fileIdentifier, PATHINFO_EXTENSION);
        if (file_exists($newTemporaryFilename)) {
            throw new FileOperationErrorException(
                'Could not rename temporary file in database FAL driver to contain the correct extension, '
                . 'because a file with the correct extension already exists.',
                1580145965
            );
        }
        $renameResult = rename($temporaryFileName, $newTemporaryFilename);
        if (false === $renameResult) {
            throw new FileOperationErrorException(
                'Could not rename temporary file in database FAL driver to contain the correct extension.',
                1580145901
            );
        }

        $this->tempfileNames[] = $newTemporaryFilename;

        return $newTemporaryFilename;
    }

    private function getDatabaseConnection(): Connection
    {
        if (null !== $this->databaseConnection) {
            return $this->databaseConnection;
        }

        /** @var ConnectionPool $connectionPool */
        $connectionPool = GeneralUtility::makeInstance(ConnectionPool::class);
        return $connectionPool->getConnectionForTable(self::TABLENAME);
    }

    public function __sleep()
    {
        $this->databaseConnection = null;
    }

    public function __wakeup()
    {
        $this->databaseConnection = $this->getDatabaseConnection();
    }
}
