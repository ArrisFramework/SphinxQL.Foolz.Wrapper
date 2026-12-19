<?php

namespace Arris\Toolkit\SphinxQL;

use Closure;
use Exception;
use InvalidArgumentException;
use Foolz\SphinxQL\Drivers\ConnectionInterface;
use Foolz\SphinxQL\Drivers\Mysqli\Connection;
use Foolz\SphinxQL\Drivers\ResultSetInterface;
use Foolz\SphinxQL\Exception\ConnectionException;
use Foolz\SphinxQL\Exception\DatabaseException;
use Foolz\SphinxQL\Exception\SphinxQLException;
use Foolz\SphinxQL\Helper;
use Foolz\SphinxQL\SphinxQL;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use function array_key_exists;
use function array_values;
use function is_array;
use function is_int;
use function is_null;
use function is_numeric;
use function is_object;
use function method_exists;
use function strlen;
use function trim;

/**
 *
 */
class FoolzWrapper implements FoolzWrapperInterface
{
    private const DEFAULT_OPTIONS = [
        'chunk_length'          => 500,
        'log_rows_inside_chunk' => true,
        'log_total_rows_found'  => true,
        'log_before_chunk'      => true,
        'log_after_chunk'       => true,
        'sleep_after_chunk'     => true,
        'sleep_time'            => 1,
        'log_before_index'      => true,
        'log_after_index'       => true,
    ];

    private static string $host = '127.0.0.1';

    private static int $port = 9306;

    /**
     * rebuild_logging_options
     *
     * @var array<string, mixed>
     */
    private static array $options = self::DEFAULT_OPTIONS;

    private static ?ConnectionInterface $connection = null;

    private static ?SphinxQL $instance = null;

    private static ?LoggerInterface $logger = null;

    private static ?Closure $messenger = null;

    /**
     * Инициализирует статический интерфейс к методам
     *
     * @param string $sphinx_connection_host
     * @param string $sphinx_connection_port
     * @param array<string, mixed> $options
     * @param LoggerInterface|null $logger
     */
    public static function init(string $sphinx_connection_host, string $sphinx_connection_port, array $options = [], ?LoggerInterface $logger = null): void
    {
        self::$host = $sphinx_connection_host;
        self::$port = (int)$sphinx_connection_port;

        $chunk_length = (int)self::setOption($options, 'chunk_length', self::DEFAULT_OPTIONS['chunk_length']);
        if ($chunk_length < 1) {
            throw new InvalidArgumentException('Option "chunk_length" must be a positive integer.');
        }

        $sleep_time = (int)self::setOption($options, 'sleep_time', self::DEFAULT_OPTIONS['sleep_time']);
        if ($sleep_time < 0) {
            throw new InvalidArgumentException('Option "sleep_time" must be a non-negative integer.');
        }

        self::$options = [
            'chunk_length'          => $chunk_length,
            'log_rows_inside_chunk' => (bool)self::setOption($options, 'log_rows_inside_chunk', self::DEFAULT_OPTIONS['log_rows_inside_chunk']),
            'log_total_rows_found'  => (bool)self::setOption($options, 'log_total_rows_found', self::DEFAULT_OPTIONS['log_total_rows_found']),
            'log_before_chunk'      => (bool)self::setOption($options, 'log_before_chunk', self::DEFAULT_OPTIONS['log_before_chunk']),
            'log_after_chunk'       => (bool)self::setOption($options, 'log_after_chunk', self::DEFAULT_OPTIONS['log_after_chunk']),
            'sleep_after_chunk'     => $sleep_time === 0 ? false : (bool)self::setOption($options, 'sleep_after_chunk', self::DEFAULT_OPTIONS['sleep_after_chunk']),
            'sleep_time'            => $sleep_time,
            'log_before_index'      => (bool)self::setOption($options, 'log_before_index', self::DEFAULT_OPTIONS['log_before_index']),
            'log_after_index'       => (bool)self::setOption($options, 'log_after_index', self::DEFAULT_OPTIONS['log_after_index']),
        ];

        self::$logger = $logger ?? new NullLogger();
    }

    /**
     * Устанавливает консольный мессенджер
     *
     * @param callable $messenger
     * @return void
     */
    public static function setConsoleMessenger(callable $messenger): void
    {
        self::$messenger = Closure::fromCallable($messenger);
    }

    /**
     * Создает коннекшен и устанавливает параметры подключения: хост и порт
     *
     * @return ConnectionInterface
     */
    public static function initConnection(): ConnectionInterface
    {
        $connection = new Connection();
        $connection->setParams([
            'host' => (string) self::$host,
            'port' => (int) self::$port
        ]);

        return $connection;
    }

    /**
     * Создает инстанс на основе сохраненного в классе коннекшена
     *
     * @param ConnectionInterface $connection
     * @return SphinxQL
     */
    public static function getInstance(ConnectionInterface $connection): SphinxQL
    {
        return (new SphinxQL($connection));
    }

    /**
     * Создает инстанс SphinxQL (для однократного обновления)
     *
     * @return SphinxQL
     */
    public static function createInstance(): SphinxQL
    {
        self::$connection = self::initConnection();
        self::$instance = self::getInstance(self::$connection);

        return self::$instance;
    }

    /**
     * Замещает (REPLACE) реалтайм-индекс по набору данных
     *
     * @param string $index_name
     * @param array<string, mixed> $dataset
     * @return ResultSetInterface|null
     *
     * @throws DatabaseException
     * @throws ConnectionException
     * @throws SphinxQLException
     */
    public static function rt_ReplaceIndex(string $index_name, array $dataset = []): ?ResultSetInterface
    {
        if (empty($dataset)) {
            return null;
        }

        return self::createInstance()
            ->replace()
            ->into($index_name)
            ->set($dataset)
            ->execute();
    }

    /**
     * Обновляет (UPDATE) реалтайм-индекс по набору данных
     * с созданием коннекшена "сейчас"
     *
     * @param string $index_name
     * @param array<string, mixed> $dataset
     * @return ResultSetInterface|null
     *
     * @throws DatabaseException
     * @throws ConnectionException
     * @throws SphinxQLException
     */
    public static function rt_UpdateIndex(string $index_name, array $dataset = []): ?ResultSetInterface
    {
        if (empty($dataset)) {
            return null;
        }

        return self::createInstance()
            ->update($index_name)
            ->set($dataset)
            ->execute();
    }

    /**
     * Удаляет строку реалтайм-индекса по значению нестрокового поля.
     *
     * @todo: при передаче параметра требуется его приведение к типу поля. Для поля 'id' это тип INT.
     *
     * В случае multi-valued атрибута нужно удалять строки для каждого значения атрибута.
     *
     * @param string $index_name        -- индекс
     * @param string $field             -- поле для поиска индекса
     * @param null $field_value         -- значение для поиска индекса
     * @return ResultSetInterface|null
     *
     * @throws DatabaseException
     * @throws ConnectionException
     * @throws SphinxQLException
     */
    public static function rt_DeleteIndex(string $index_name, string $field, mixed $field_value = null): ?ResultSetInterface
    {
        if (!is_null($field_value)) {
            return self::createInstance()
                ->delete()
                ->from([$index_name])
                ->where($field, '=', $field_value)
                ->execute();
        }

        return null;
    }

    /**
     * Удаляет строку реалтайм-индекса по значению текстового поля, например '@title поликлиника'
     *
     * @param string $index_name        -- индекс
     * @param string $field             -- поле для поиска индекса
     * @param string $field_value       -- значение для поиска индекса (важно: тип значения должен совпадать)
     * @return ResultSetInterface|null
     *
     * @throws InvalidArgumentException
     * @throws DatabaseException
     * @throws ConnectionException
     * @throws SphinxQLException
     */
    public static function rt_DeleteIndexMatch(string $index_name, string $field, string $field_value): ?ResultSetInterface
    {
        if (trim($field_value) === '') {
            throw new InvalidArgumentException('Argument "field_value" must not be empty.');
        }

        return self::createInstance()
            ->delete()
            ->from([$index_name])
            ->match($field, $field_value)
            ->execute();
    }

    /**
     * Делает truncate index с реконфигурацией по умолчанию
     *
     * @param string $index_name
     * @param bool $is_reconfigure
     * @return bool
     */
    public static function rt_TruncateIndex(string $index_name, bool $is_reconfigure = true): bool
    {
        if (empty($index_name)) {
            return false;
        }

        $with = $is_reconfigure ? 'WITH RECONFIGURE' : '';

        self::createInstance()
            ->query("TRUNCATE RTINDEX {$index_name} {$with}")
            ->execute();

        return true;
    }


    /**
     *
     * @param ConnectionInterface $connection
     * @return array<string, mixed>
     *
     * @throws ConnectionException
     * @throws DatabaseException
     * @throws SphinxQLException
     */
    public static function showMeta(ConnectionInterface $connection): array
    {
        return (new Helper($connection))->showMeta()->execute()->fetchAllAssoc();
    }

    /**
     * Возвращает версию поискового движка
     *
     * @param ConnectionInterface $connection
     * @return string|null
     * @throws ConnectionException
     * @throws DatabaseException
     */
    public static function getVersion(ConnectionInterface $connection): ?string
    {
        $row = $connection->query("SHOW STATUS LIKE 'version%'")->fetchAssoc();
        if (!is_array($row)) {
            return null;
        }

        if (isset($row['Value'])) {
            return (string)$row['Value'];
        }

        if (isset($row['version'])) {
            return (string)$row['version'];
        }

        $values = array_values($row);

        return isset($values[1]) ? (string)$values[1] : null;
    }

    /**
     * Unused?
     *
     *
     * @param string $search_query
     * @param string $source_index
     * @param string $sort_field
     * @param string $sort_order
     * @param int $limit
     * @param array<string, int> $option_weight
     * @return array<int, mixed>
     *
     * @throws ConnectionException
     * @throws DatabaseException
     * @throws SphinxQLException
     */
    public static function getDataset(string $search_query, string $source_index, string $sort_field, string $sort_order = 'DESC', int $limit = 5, array $option_weight = []): array
    {
        $found_dataset = [];
        $compiled_request = '';

        if (empty($source_index)) {
            return $found_dataset;
        }

        try {
            $search_request = self::createInstance()
                ->select()
                ->from([$source_index]);

            if (!empty($sort_field)) {
                $search_request = $search_request
                    ->orderBy($sort_field, $sort_order);
            }

            if (!empty($option_weight)) {
                $search_request = $search_request
                    ->option('field_weights', $option_weight);
            }

            if (is_numeric($limit)) {
                $search_request = $search_request
                    ->limit($limit);
            }

            if (strlen($search_query) > 0) {
                $search_request = $search_request
                    ->match(['title'], $search_query);
            }

            $search_request = $search_request->compile();
            $compiled_request = (string)$search_request->getCompiled();

            $search_result = $search_request->execute();

            while ($row = $search_result->fetchAssoc()) {
                $found_dataset[] = $row['id'];
            }

        } catch (Exception $e) {

            $meta = [];
            if (self::$connection !== null) {
                try {
                    $meta = self::showMeta(self::$connection);
                } catch (\Throwable $metaException) {
                    $meta = ['meta_error' => $metaException->getMessage()];
                }
            }

            $logger = self::logger();

            $request_uri = ($_SERVER['HTTP_HOST'] ?? '') . ($_SERVER['REQUEST_URI'] ?? '');

            $logger->error(
                self::class . '::' . __METHOD__ .
                ": Error fetching data from [{$source_index}] : " .
                $e->getMessage(),
                [
                    $e->getCode(),
                    \htmlspecialchars(\urldecode($request_uri)),
                    $compiled_request,
                    $meta
                ]
            );
        }
        return $found_dataset;
    } // get_IDs_DataSet()

    /**
     * Unused
     *
     * Параметр $pdo_connection намеренно не типизирован как PDO: в legacy-контурах
     * используется коннектор arris.database, который может не наследовать PDO,
     * но предоставляет совместимые методы query()/fetch()/fetchColumn().
     *
     * @param object $pdo_connection PDO-совместимый коннектор с методом query()
     * @param string $sql_source_table
     * @param string $sphinx_index
     * @param Closure $make_updateset_method
     * @param string $condition
     * @return int
     * @throws InvalidArgumentException
     * @throws \RuntimeException
     * @throws DatabaseException
     * @throws ConnectionException
     * @throws SphinxQLException
     */
    public static function rt_RebuildAbstractIndex($pdo_connection, string $sql_source_table, string $sphinx_index, Closure $make_updateset_method, string $condition = ''): int
    {
        if (!is_object($pdo_connection) || !method_exists($pdo_connection, 'query')) {
            throw new InvalidArgumentException('PDO connection must provide a query() method.');
        }

        $messenger = self::messenger();
        $chunk_size = self::$options['chunk_length'] ?? self::DEFAULT_OPTIONS['chunk_length'];
        if (!is_int($chunk_size) || $chunk_size < 1) {
            $chunk_size = (int)$chunk_size;
            if ($chunk_size < 1) {
                throw new InvalidArgumentException('Option "chunk_length" must be a positive integer.');
            }
        }

        $count_statement = $pdo_connection->query(
            "SELECT COUNT(*) as cnt FROM {$sql_source_table} " . ($condition != '' ? " WHERE {$condition} " : ' ')
        );
        if (!is_object($count_statement) || !method_exists($count_statement, 'fetchColumn')) {
            throw new \RuntimeException('PDO count query did not return a valid statement.');
        }

        $total_count = $count_statement->fetchColumn();
        if ($total_count === false) {
            throw new \RuntimeException('PDO count query failed to fetch the row count.');
        }
        $total_count = (int)$total_count;

        self::rt_TruncateIndex($sphinx_index);

        $total_updated = 0;

        if (self::$options['log_before_index']) {
            call_user_func_array($messenger, [
                "<font color='yellow'>[{$sphinx_index}]</font> index : ",
                false
            ]);
        }

        if (self::$options['log_total_rows_found']) {
            call_user_func_array($messenger, [
                "<font color='green'>{$total_count}</font> elements found for rebuild."
            ]);
        }

        // iterate chunks
        for ($i = 0; $i < ceil($total_count / $chunk_size); $i++) {
            $offset = $i * $chunk_size;

            if (self::$options['log_before_chunk']) {
                call_user_func_array($messenger, [
                    "Rebuilding elements from <font color='green'>{$offset}</font>, <font color='yellow'>{$chunk_size}</font> count... ",
                    false
                ]);
            }

            $query_chunk_data = "SELECT * FROM {$sql_source_table} ";
            $query_chunk_data.= $condition != '' ? " WHERE {$condition} " : ' ';
            $query_chunk_data.= "ORDER BY id DESC LIMIT {$offset}, {$chunk_size} ";

            $sth = $pdo_connection->query($query_chunk_data);
            if (!is_object($sth) || !method_exists($sth, 'fetch')) {
                throw new \RuntimeException('PDO chunk query did not return a valid statement.');
            }

            // iterate inside chunk
            while ($item = $sth->fetch()) {
                if (self::$options['log_rows_inside_chunk']) {
                    call_user_func_array($messenger, [
                        "{$sql_source_table}: {$item['id']}"
                    ]);
                }

                // $update_set = $make_updateset_method($item); // call closure
                $update_set = call_user_func($make_updateset_method,  $item );

                self::replaceIndexRow($sphinx_index, $update_set);

                $total_updated++;
            } // while

            $breakline_after_chunk = !self::$options['sleep_after_chunk'];

            if (self::$options['log_after_chunk']) {
                call_user_func_array($messenger, [
                    "Updated RT-index <font color='yellow'>{$sphinx_index}</font>.",
                    $breakline_after_chunk
                ]);
            } else {
                call_user_func_array($messenger, [
                    "<strong>Ok</strong>",
                    $breakline_after_chunk
                ]);
            }

            if (self::$options['sleep_after_chunk']) {
                call_user_func_array($messenger, [
                    "  ZZZZzzz for " . self::$options['sleep_time'] . " second(s)... ",
                    false
                ]);
                sleep((int)self::$options['sleep_time']);
                call_user_func_array($messenger, [
                    "I woke up!"
                ]);
            }
        } // for

        if (self::$options['log_after_index']) {
            call_user_func_array($messenger, [
                "Total updated <strong>{$total_updated}</strong> elements for <font color='yellow'>{$sphinx_index}</font> RT-index. <br>"
            ]);
        }

        return $total_updated;
    }


    /**
     * Заменяет одну строчку в индексе. Никаких prepared statements.
     *
     * @param string $index
     * @param array<string, mixed> $dataset
     * @return void
     * @throws DatabaseException
     * @throws ConnectionException
     * @throws SphinxQLException
     */
    private static function replaceIndexRow(string $index = '', array $dataset = []): void
    {
        if (empty($index)) {
            return;
        }
        if (empty($dataset)) {
            return;
        }

        $connection = self::$connection ?? self::initConnection();
        self::$connection = $connection;

        self::getInstance($connection)
            ->replace()
            ->into($index)
            ->set($dataset)
            ->execute();
    }

    private static function logger(): LoggerInterface
    {
        return self::$logger ??= new NullLogger();
    }

    private static function messenger(): Closure
    {
        return self::$messenger ??= static function ($message = '', $linebreak = true): void {
            echo $message;
            if ($linebreak) {
                echo PHP_EOL;
            }
        };
    }

    /**
     *
     * @param array<string, mixed> $options
     * @param string|null $key
     * @param mixed $default_value
     * @return mixed
     */
    protected static function setOption(array $options = [], ?string $key = null, mixed $default_value = null): mixed
    {
        if (is_null($key)) {
            return $default_value;
        }

        return array_key_exists($key, $options) ? $options[ $key ] : $default_value;
    }

}

# -eof- #