<?php

namespace DreamFactory\Core\Trino\Tests\Database;

use DreamFactory\Core\Database\Schema\TableSchema;
use DreamFactory\Core\Exceptions\BadRequestException;
use DreamFactory\Core\Trino\Database\TrinoConnection;
use DreamFactory\Core\Trino\Resources\TrinoTable;
use Illuminate\Container\Container;
use Illuminate\Support\Facades\Facade;
use Illuminate\Support\Facades\Log;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * TrinoConnection writes bound values into the statement text as typed literals,
 * one placeholder at a time, in a single pass over the original text.
 */
class TrinoConnectionTest extends TestCase
{
    private const QUERY = 'select * from t where a = ? and b = ? and c = ?';

    /** Statements passed to the Log facade by TrinoConnection::select(). */
    private ?object $log = null;

    protected function setUp(): void
    {
        parent::setUp();

        $this->log = new class {
            public array $statements = [];

            public function __call($method, $args)
            {
                if (is_array($args[0] ?? null) && array_key_exists('$query', $args[0])) {
                    $this->statements[] = $args[0]['$query'];
                }
            }
        };
        $app = new Container();
        $app->instance('log', $this->log);
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication($app);
        if (!class_exists('Log', false)) {
            class_alias(Log::class, 'Log');
        }
    }

    protected function tearDown(): void
    {
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication(null);
        parent::tearDown();
    }

    private function connection(): TrinoConnection
    {
        return new TrinoConnection(null, '', '', []);
    }

    /**
     * Run a statement through select() with no ODBC server behind it and return the
     * statement text it sent (the same text select() writes to the debug log).
     */
    private function selectedStatement(callable $run): string
    {
        try {
            $run();
        } catch (\Throwable $e) {
            // No ODBC connection in unit tests; the statement text is logged before it runs.
        }
        $this->assertNotEmpty($this->log->statements, 'select() did not produce a statement');

        return end($this->log->statements);
    }

    public function testWritesOrdinaryValuesAsQuotedStrings(): void
    {
        $this->assertSame(
            "select * from t where a = 'plain' and b = 'MARKER_TEXT' and c = 'z'",
            $this->connection()->substituteBindings(self::QUERY, ['plain', 'MARKER_TEXT', 'z'])
        );
    }

    #[DataProvider('textValueProvider')]
    public function testEachTextValueStaysInsideItsOwnLiteral(string $value): void
    {
        $literal = "'" . str_replace("'", "''", $value) . "'";

        $this->assertSame(
            "select * from t where a = $literal and b = 'MARKER_TEXT' and c = 'z'",
            $this->connection()->substituteBindings(self::QUERY, [$value, 'MARKER_TEXT', 'z'])
        );
    }

    public static function textValueProvider(): array
    {
        return [
            'question mark'              => ['?'],
            'two question marks'         => ['??'],
            'replacement reference $0'   => ['$0'],
            'replacement reference $1'   => ['$1'],
            'replacement reference \\0'  => ['\\0'],
            'replacement reference \\1'  => ['\\1'],
            'braced reference ${1}'      => ['${1}'],
            'single quote'               => ["it's"],
            'quoted question mark'       => ["'?'"],
            'two single quotes'          => ["''"],
            'double quote'               => ['say "?"'],
            'backslash before quote'     => ["a\\'b"],
            'line comment marker'        => ['-- ?'],
            'block comment marker'       => ['/* ? */'],
            'multibyte text'             => ['café 日本 ü'],
            'empty string'               => [''],
        ];
    }

    #[DataProvider('typedValueProvider')]
    public function testWritesTypedLiterals($value, string $expected): void
    {
        $this->assertSame(
            "select * from t where a = $expected and b = 'MARKER_TEXT' and c = 'z'",
            $this->connection()->substituteBindings(self::QUERY, [$value, 'MARKER_TEXT', 'z'])
        );
    }

    public static function typedValueProvider(): array
    {
        return [
            'integer'                => [42, '42'],
            'negative integer'       => [-3, '(-3)'],
            'float'                  => [1.5, '1.5'],
            'numeric string'         => ['42', '42'],
            'decimal string'         => ['1.500000', '1.500000'],
            'exponent string'        => ['1e3', '1e3'],
            'negative string'        => ['-2.5', '(-2.5)'],
            'signed string'          => ['+7', '+7'],
            'padded numeric string'  => [" 7 \n", '7'],
            'true'                   => [true, 'TRUE'],
            'false'                  => [false, 'FALSE'],
            'null'                   => [null, 'NULL'],
            'stringable'             => [new class { public function __toString(): string { return "o'k?"; } }, "'o''k?'"],
        ];
    }

    public function testLeavesQuestionMarksInLiteralsIdentifiersAndCommentsAsWritten(): void
    {
        $query = "select '?' as q, \"a?b\", 'it''s ?' from \"c\".\"s\".\"t?\" -- note ? '\n"
            . "where x = ? /* ? ' */ and y = ?";

        $this->assertSame(
            "select '?' as q, \"a?b\", 'it''s ?' from \"c\".\"s\".\"t?\" -- note ? '\n"
            . "where x = 1 /* ? ' */ and y = 'v'",
            $this->connection()->substituteBindings($query, [1, 'v'])
        );
    }

    public function testLeavesStatementsWithoutPlaceholdersUnchanged(): void
    {
        $query = 'SHOW COLUMNS FROM "cat"."sch"."it\'s ?"';

        $this->assertSame($query, $this->connection()->substituteBindings($query));
    }

    public function testRequiresOneValuePerPlaceholder(): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->connection()->substituteBindings(self::QUERY, ['x', 'y']);
    }

    public function testRequiresOnePlaceholderPerValue(): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->connection()->substituteBindings("select * from t where a = '?'", ['x']);
    }

    #[DataProvider('rejectedValueProvider')]
    public function testReportsValuesThatCannotBeWritten($value, string $exception): void
    {
        $this->expectException($exception);
        $this->connection()->substituteBindings('select * from t where a = ?', [$value]);
    }

    public static function rejectedValueProvider(): array
    {
        return [
            'NUL character'      => ["a\0b", BadRequestException::class],
            'invalid UTF-8'      => ["\xC3(", BadRequestException::class],
            'infinite float'     => [INF, BadRequestException::class],
            'not a number'       => [NAN, BadRequestException::class],
            'array'              => [['a'], \InvalidArgumentException::class],
            'plain object'       => [new \stdClass(), \InvalidArgumentException::class],
        ];
    }

    public function testSelectSendsTheSubstitutedStatement(): void
    {
        $connection = $this->connection();

        $statement = $this->selectedStatement(
            fn () => $connection->select(self::QUERY, ['?', 'MARKER_TEXT', 'z'])
        );

        $this->assertSame("select * from t where a = '?' and b = 'MARKER_TEXT' and c = 'z'", $statement);
    }

    public function testTableQueriesAndCountsKeepEachValueInItsLiteral(): void
    {
        $connection = $this->connection();
        $builder = $connection->table('cat.sch.docs')
            ->whereRaw('(("name" = ?) AND ("owner" = ?))', ['?', 'MARKER_TEXT']);

        $table = (new \ReflectionClass(TrinoTable::class))->newInstanceWithoutConstructor();
        \Closure::bind(function () use ($connection) {
            $this->parent = new class($connection) {
                public function __construct(private $connection)
                {
                }

                public function getConnection()
                {
                    return $this->connection;
                }
            };
        }, $table, TrinoTable::class)();

        $getQueryResults = \Closure::bind(function () use ($builder) {
            return $this->getQueryResults(new TableSchema(['name' => 'docs']), $builder, ['limit' => 5, 'offset' => 2]);
        }, $table, TrinoTable::class);

        $records = $this->selectedStatement($getQueryResults);
        $this->assertSame(
            'select * from "cat"."sch"."docs" where (("name" = \'?\') AND ("owner" = \'MARKER_TEXT\')) OFFSET 2 LIMIT 5',
            $records
        );

        $count = $this->selectedStatement(fn () => (clone $builder)->count());
        $this->assertSame(
            'select count(*) as "aggregate" from "cat"."sch"."docs" where (("name" = \'?\') AND ("owner" = \'MARKER_TEXT\'))',
            $count
        );
    }
}
