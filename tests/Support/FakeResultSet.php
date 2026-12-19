<?php

declare(strict_types=1);

namespace Arris\Toolkit\SphinxQL\Tests\Support;

use Foolz\SphinxQL\Drivers\ResultSetInterface;

class FakeResultSet implements ResultSetInterface
{
    /** @var array<int, array<string, mixed>> */
    private array $rows;

    private int $cursor = 0;

    /**
     * @param array<int, array<string, mixed>> $rows
     */
    public function __construct(array $rows = [])
    {
        $this->rows = array_values($rows);
    }

    public function store(): self
    {
        return $this;
    }

    public function getStored(): array|int
    {
        return $this->rows;
    }

    public function hasRow(int $row): bool
    {
        return $row >= 0 && $row < count($this->rows);
    }

    public function toRow(int $row): self
    {
        $this->cursor = $row;

        return $this;
    }

    public function hasNextRow(): bool
    {
        return $this->cursor + 1 < count($this->rows);
    }

    public function toNextRow(): self
    {
        $this->cursor++;

        return $this;
    }

    public function getAffectedRows(): int
    {
        return 0;
    }

    public function fetchAllAssoc(): array
    {
        return $this->rows;
    }

    public function fetchAllNum(): array
    {
        return array_map(static fn (array $row): array => array_values($row), $this->rows);
    }

    public function fetchAssoc(): ?array
    {
        return $this->rows[$this->cursor] ?? null;
    }

    public function fetchNum(): ?array
    {
        $row = $this->fetchAssoc();

        return $row === null ? null : array_values($row);
    }

    public function freeResult(): self
    {
        return $this;
    }

    public function offsetExists(mixed $offset): bool
    {
        return isset($this->rows[$offset]);
    }

    public function offsetGet(mixed $offset): mixed
    {
        return $this->rows[$offset] ?? null;
    }

    public function offsetSet(mixed $offset, mixed $value): void
    {
        if ($offset === null) {
            $this->rows[] = $value;
            return;
        }

        $this->rows[$offset] = $value;
    }

    public function offsetUnset(mixed $offset): void
    {
        unset($this->rows[$offset]);
    }

    public function current(): mixed
    {
        return $this->fetchAssoc();
    }

    public function next(): void
    {
        $this->cursor++;
    }

    public function key(): mixed
    {
        return $this->cursor;
    }

    public function valid(): bool
    {
        return $this->hasRow($this->cursor);
    }

    public function rewind(): void
    {
        $this->cursor = 0;
    }

    public function count(): int
    {
        return count($this->rows);
    }
}
