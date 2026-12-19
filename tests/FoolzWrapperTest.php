<?php

declare(strict_types=1);

namespace Arris\Toolkit\SphinxQL\Tests;

use Arris\Toolkit\SphinxQL\FoolzWrapper;
use Arris\Toolkit\SphinxQL\FoolzWrapperException;
use Arris\Toolkit\SphinxQL\Tests\Support\FakeConnection;
use Foolz\SphinxQL\SphinxQL;
use InvalidArgumentException;
use PHPUnit\Framework\TestCase;

class FoolzWrapperTest extends TestCase
{
    public function testInitThrowsOnInvalidChunkLength(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('chunk_length');

        FoolzWrapper::init('127.0.0.1', '9306', ['chunk_length' => 0]);
    }

    public function testInitThrowsOnNegativeSleepTime(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('sleep_time');

        FoolzWrapper::init('127.0.0.1', '9306', ['sleep_time' => -1]);
    }

    public function testInitWithZeroSleepDisablesSleepAfterChunk(): void
    {
        FoolzWrapper::init('127.0.0.1', '9306', ['sleep_time' => 0]);

        $this->addToAssertionCount(1);
    }

    public function testSetConsoleMessengerAcceptsNonClosureCallable(): void
    {
        FoolzWrapper::setConsoleMessenger('trim');

        $this->addToAssertionCount(1);
    }

    public function testGetVersionReturnsValue(): void
    {
        $connection = new FakeConnection([['version' => 'manticore 7.0']]);

        self::assertSame('manticore 7.0', FoolzWrapper::getVersion($connection));
        self::assertSame(["SHOW STATUS LIKE 'version%'"], $connection->queries);
    }

    public function testGetVersionSupportsManticoreStatusColumns(): void
    {
        $connection = new FakeConnection([[
            'Counter' => 'version',
            'Value' => '17.5.1',
        ]]);

        self::assertSame('17.5.1', FoolzWrapper::getVersion($connection));
    }

    public function testGetVersionReturnsNullWhenVersionIsMissing(): void
    {
        self::assertNull(FoolzWrapper::getVersion(new FakeConnection([])));
    }

    public function testGetInstanceReturnsSphinxQL(): void
    {
        $instance = FoolzWrapper::getInstance(new FakeConnection());

        self::assertInstanceOf(SphinxQL::class, $instance);
    }

    public function testDeleteIndexMatchRejectsEmptyValue(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('field_value');

        FoolzWrapper::rt_DeleteIndexMatch('rt_articles', 'title', '   ');
    }

    public function testRebuildRejectsInvalidConnection(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('query()');

        FoolzWrapper::rt_RebuildAbstractIndex('not-an-object', 'articles', 'rt_articles', static fn (array $row): array => $row);
    }

    public function testEmptyDatasetMethodsDoNotRequireInitializedConnection(): void
    {
        self::assertNull(FoolzWrapper::rt_ReplaceIndex('rt_articles', []));
        self::assertNull(FoolzWrapper::rt_UpdateIndex('rt_articles', []));
        self::assertSame([], FoolzWrapper::getDataset('', '', ''));
    }

    public function testExceptionFactory(): void
    {
        $exception = FoolzWrapperException::create('test');

        self::assertInstanceOf(FoolzWrapperException::class, $exception);
        self::assertSame('test', $exception->getMessage());
    }
}
