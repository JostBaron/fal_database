<?php

declare(strict_types=1);

namespace Jbaron\FalDatabase\Tests\Functional\Configuration;

use Jbaron\FalDatabase\Driver\DatabaseDriver;
use Jbaron\FalDatabase\Tests\Functional\AbstractFunctionalTestCase;
use PHPUnit\Framework\Attributes\Test;
use TYPO3\CMS\Core\Schema\TcaSchemaFactory;
use TYPO3\CMS\Core\Utility\GeneralUtility;

/**
 * The driver has no configuration, but TYPO3 still reads its FlexForm, and loops over
 * the fields without checking that they are an array.
 */
class DriverFlexFormTest extends AbstractFunctionalTestCase
{
    private const FLEX_FORM = 'FILE:EXT:fal_database/Configuration/FlexForm/DriverFlexForm.xml';

    #[Test]
    public function fieldsAreAnEmptyArray(): void
    {
        $path = GeneralUtility::getFileAbsFileName(substr(self::FLEX_FORM, strlen('FILE:')));

        $structure = GeneralUtility::xml2array((string)file_get_contents($path));

        self::assertIsArray($structure);
        self::assertSame([], $structure['ROOT']['el'] ?? null);
    }

    /**
     * TYPO3 builds the schema in the first request with an empty cache. A warning there
     * stops every request of installations that turn warnings into exceptions.
     */
    #[Test]
    public function tcaSchemaIsBuiltWithoutWarnings(): void
    {
        // Otherwise, the schema is built without reading the FlexForm.
        $storageTca = $GLOBALS['TCA']['sys_file_storage'];
        self::assertSame(
            self::FLEX_FORM,
            // TYPO3 14
            $storageTca['types'][DatabaseDriver::DRIVER_KEY]['columnsOverrides']['configuration']['config']['ds']
            // TYPO3 13
            ?? $storageTca['columns']['configuration']['config']['ds'][DatabaseDriver::DRIVER_KEY]
            ?? null
        );
        $schemaFactory = $this->get(TcaSchemaFactory::class);

        self::withWarningsAsExceptions(
            static fn () => $schemaFactory->rebuild($GLOBALS['TCA'])
        );

        self::assertTrue($schemaFactory->has('sys_file_storage'));
    }
}
