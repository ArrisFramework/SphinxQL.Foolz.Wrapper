<?php

declare(strict_types=1);

namespace Arris\Toolkit\SphinxQL\Tests\Support;

use Foolz\SphinxQL\Drivers\ConnectionInterface;
use Foolz\SphinxQL\Drivers\MultiResultSetInterface;
use Foolz\SphinxQL\Drivers\ResultSetInterface;
use Foolz\SphinxQL\Expression;
use LogicException;

class FakeConnection implements ConnectionInterface
{
    /** @var array<int, array<string, mixed>> */
    public array $rows;

    /** @var array<int, string> */
    public array $queries = [];

    /**
     * @param array<int, array<string, mixed>> $rows
     */
    public function __construct(array $rows = [])
    {
        $this->rows = $rows;
    }

    public function query(string $query): ResultSetInterface
    {
        $this->queries[] = $query;

        return new FakeResultSet($this->rows);
    }

    public function multiQuery(array $queue): MultiResultSetInterface
    {
        throw new LogicException('Not implemented in fake connection.');
    }

    public function escape(string $value): string
    {
        return $value;
    }

    public function quote(Expression|string|null|bool|array|int|float $value): string|int|float
    {
        return is_scalar($value) ? (string)$value : '';
    }

    public function quoteArr(array $array = []): array
    {
        return $array;
    }
}
