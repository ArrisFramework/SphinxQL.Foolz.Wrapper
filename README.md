# Arris µFramework SphinxQL Wrapper over Foolz/SphinxQueryBuilder library

Обёртка над `foolz/sphinxql-query-builder` для работы с RT-индексами Sphinx/Manticore через MySQLi-драйвер.

## Требования

- PHP 8.2+
- расширения `ext-mysqli`, `ext-mbstring`
- `foolz/sphinxql-query-builder` ^4.3
- `psr/log` ^3.0

## Установка

```bash
composer require karelwintersky/arris.toolkit.sphinxql-foolz-wrapper
```

## init

Инициализация статического интерфейса к методам:

```php
use Arris\Toolkit\SphinxQL\FoolzWrapper;

FoolzWrapper::init(
    getenv('SEARCH.HOST'),
    getenv('SEARCH.PORT'),
    [],
    $logger // ?Psr\Log\LoggerInterface
);
```

## rt_ReplaceIndex

Обновляет (заменяет) одну строку реалтайм-индекса по набору данных.

Важно: набор данных должен содержать ID строки в индексе (в RT-индексе нет понятия "автоинкремента" строк).

```php
public static function rt_ReplaceIndex(string $index_name, array $dataset = []): ?ResultSetInterface
```

Пример использования:

```php
$dataset = [
    'id'            =>  $id,
    'title'         =>  $item['title'],
    'short'         =>  $item['short'],
    'text'          =>  $item['text_bb'],

    'date_added'    =>  date_format(date_create_from_format('Y-m-d H:i:s', $item['cdate']), 'U'),

    'type'          =>  1,
    'photo'         =>  empty($article['photo']['file']) ? 0 : 1,
    'author'        =>  $item['author'],

    'districts_all' =>  $item['districts_all'],
    'rubrics'       =>  array_keys($item['rubrics']),
    'districts'     =>  array_keys($item['districts'])
];

FoolzWrapper::rt_ReplaceIndex('rt_articles', $dataset);
```

## rt_UpdateIndex

Обновляет (UPDATE) реалтайм-индекс по набору данных с созданием коннекшена "сейчас":

```php
public static function rt_UpdateIndex(string $index_name, array $dataset = []): ?ResultSetInterface
```

## rt_DeleteIndex

Удаляет строку из индекса по значению поля:

```php
public static function rt_DeleteIndex(string $index_name, string $field, $field_value = null): ?ResultSetInterface
```

Пример:

```php
FoolzWrapper::rt_DeleteIndex('rt_articles', 'id', $id);
```

## rt_DeleteIndexMatch

Удаляет строки RT-индекса по значению текстового поля. Пустое значение поля может удалить все строки индекса — использовать с осторожностью.

```php
public static function rt_DeleteIndexMatch(string $index_name, string $field, string $field_value = ''): ?ResultSetInterface
```

## rt_TruncateIndex

Очищает RT-индекс (с `WITH RECONFIGURE` по умолчанию):

```php
public static function rt_TruncateIndex(string $index_name, bool $is_reconfigure = true): bool
```

## rt_RebuildAbstractIndex

Перестраивает RT-индекс из таблицы источник через PDO-соединение:

```php
public static function rt_RebuildAbstractIndex(
    $pdo_connection,
    string $sql_source_table,
    string $sphinx_index,
    Closure $make_updateset_method,
    string $condition = ''
): int
```

## createInstance

Создает инстанс `Foolz\SphinxQL\SphinxQL` для однократной работы с query builder:

```php
use Arris\Toolkit\SphinxQL\FoolzWrapper;

$query = FoolzWrapper::createInstance()
    ->select(['id', 'title'])
    ->from('rt_articles')
    ->limit(10)
    ->execute();
```

## Прочие методы

- `initConnection(): ConnectionInterface` — создает MySQLi-подключение с заданными host/port;
- `getInstance(ConnectionInterface $connection): SphinxQL` — создает экземпляр query builder;
- `showMeta(ConnectionInterface $connection): array` — выполняет `SHOW META`;
- `getVersion(ConnectionInterface $connection): ?string` — возвращает версию поискового движка;
- `setConsoleMessenger(callable $messenger): void` — задает обработчик консольного вывода для rebuild-операций.
