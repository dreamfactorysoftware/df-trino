<?php

namespace DreamFactory\Core\Trino\Database;

use DreamFactory\Core\Exceptions\BadRequestException;
use Illuminate\Database\Connection;
use DreamFactory\Core\Trino\Database\Schema\TrinoSchema;
use \Illuminate\Database\Query\Builder;
use \Illuminate\Database\Query\Expression;

class TrinoConnection extends Connection
{
    /**
     * One token of statement text: a string literal ('it''s'), a quoted
     * identifier ("a""b"), a line comment, a block comment or a "?" placeholder.
     * An unterminated literal, identifier or block comment runs to the end of the text.
     */
    const QUERY_TOKEN = '/\'(?:[^\']++|\'\')*+(?:\'|\z)|"(?:[^"]++|"")*+(?:"|\z)|--[^\r\n]*+|\/\*(?:[^*]++|\*(?!\/))*+(?:\*\/|\z)|\?/';

    protected $odbcConnection;

    public function __construct($odbcConnection, $database = '', $tablePrefix = '', array $config = [])
    {
        parent::__construct($odbcConnection, $database, $tablePrefix, $config);
        $this->odbcConnection = $odbcConnection;
    }

    /**
     * Return the provided ODBC connection resource.
     */
    protected function getOdbcConnection()
    {
        return $this->odbcConnection;
    }

    /**
     * Override select method to use native ODBC functions to avoid PDO_ODBC binding issues.
     *
     * Note: Laravel 13 added a 4th parameter `array $fetchUsing = []` to
     * Illuminate\Database\Connection::select(). The override must match the
     * parent signature for LSP. The bindings are written into the statement
     * text by substituteBindings(); the new parameter is accepted for
     * compatibility but not used.
     */
    public function select($query, $bindings = [], $useReadPdo = true, array $fetchUsing = [])
    {
        if ($this->pretending()) {
            return [];
        }

        $conn = $this->getOdbcConnection();

        $query = $this->substituteBindings($query, $bindings);

        \Log::debug(['$query' => $query]);
        $result = odbc_exec($conn, $query);

        if (!$result) {
            $error = odbc_errormsg($conn);
            throw new \Exception("ODBC query failed: $error");
        }

        $rows = [];
        while ($row = odbc_fetch_array($result)) {
            $rows[] = $row;
        }

        odbc_free_result($result);

        return $rows;
    }

    /**
     * Write the bindings into the statement text as typed SQL literals.
     *
     * The statement text is read once, from left to right. Each "?" outside of
     * string literals, quoted identifiers and comments takes the next binding,
     * in order, and the text written for a binding is not read again. Trino
     * compares types strictly, so each value is written as a literal of its own
     * type (see toSqlLiteral()).
     *
     * @param string $query
     * @param array  $bindings
     *
     * @return string
     * @throws BadRequestException when a value cannot be written as a literal
     * @throws \InvalidArgumentException when the number of placeholders and bindings differ
     */
    public function substituteBindings($query, array $bindings = [])
    {
        $bindings = array_values($bindings);
        $next = 0;

        $query = preg_replace_callback(
            static::QUERY_TOKEN,
            function (array $match) use ($bindings, &$next) {
                if ('?' !== $match[0]) {
                    return $match[0];
                }
                if (!array_key_exists($next, $bindings)) {
                    throw new \InvalidArgumentException('The Trino statement has more placeholders than bound values.');
                }

                return $this->toSqlLiteral($bindings[$next++]);
            },
            (string)$query
        );

        if (null === $query) {
            throw new \RuntimeException('Failed to read the Trino statement text: ' . preg_last_error_msg());
        }
        if ($next !== count($bindings)) {
            throw new \InvalidArgumentException('The Trino statement has more bound values than placeholders.');
        }

        return $query;
    }

    /**
     * Write one value as a Trino SQL literal.
     *
     * Integers, floats and numeric strings are written as number literals, with
     * negative numbers in parentheses. Booleans are written as TRUE or FALSE,
     * null as NULL, and text as a string literal with single quotes doubled.
     *
     * @param mixed $value
     *
     * @return string
     * @throws BadRequestException
     * @throws \InvalidArgumentException
     */
    protected function toSqlLiteral($value)
    {
        if (null === $value) {
            return 'NULL';
        }
        if (is_bool($value)) {
            return $value ? 'TRUE' : 'FALSE';
        }
        if (is_int($value) || is_float($value) || (is_string($value) && is_numeric($value))) {
            if (is_float($value) && !is_finite($value)) {
                throw new BadRequestException('Numeric values sent to Trino must be finite numbers.');
            }
            // is_numeric() accepts surrounding whitespace; the rest is digits, sign, point and exponent.
            $number = trim((string)$value, " \t\n\r\v\f");

            return str_starts_with($number, '-') ? '(' . $number . ')' : $number;
        }
        if (is_string($value) || $value instanceof \Stringable) {
            $value = (string)$value;
            if (str_contains($value, "\0")) {
                throw new BadRequestException('Values sent to Trino cannot contain NUL characters.');
            }
            if (false === preg_match('//u', $value)) {
                throw new BadRequestException('Values sent to Trino must be valid UTF-8 text.');
            }

            return "'" . str_replace("'", "''", $value) . "'";
        }

        throw new \InvalidArgumentException(
            'Values of type ' . get_debug_type($value) . ' cannot be written into a Trino statement.'
        );
    }

    /**
     * Close ODBC connection on destruct.
     */
    public function __destruct()
    {
        if ($this->odbcConnection) {
            odbc_close($this->odbcConnection);
        }
    }

    /**
     * Properly quote a Trino table name: catalog.schema.table (table may contain dots/colons)
     */
    protected function trinoQuoteTableName($fullName)
    {
        $parts = explode('.', $fullName, 3);
        if (count($parts) < 3) {
            throw new \Exception("Invalid Trino table name: $fullName");
        }
        list($catalog, $schema, $table) = $parts;
        return '"' . $catalog . '"."' . $schema . '"."' . $table . '"';
    }

    public function table($table, $as = null)
    {
        $processor = $this->getPostProcessor();
        $grammar = $this->getQueryGrammar();
        $query = new Builder($this, $grammar, $processor);

        // If the table name is a string with at least two dots, quote as Trino expects
        if (is_string($table) && substr_count($table, '.') >= 2) {
            $table = new Expression($this->trinoQuoteTableName($table));
        }

        \Log::debug(['$table' => $table]);
        return $query->from($table, $as);
    }
}
