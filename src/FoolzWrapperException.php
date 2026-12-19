<?php

namespace Arris\Toolkit\SphinxQL;

use Exception;

/**
 * @todo: должен принимать расширенные параметры:
 * - message (string)
 * - code (int)
 * - url (string)
 * - sql query (string)
 * - meta (array)
 */
class FoolzWrapperException extends Exception
{
    public static function create(string $message = ''): self
    {
        return new self($message);
    }

}