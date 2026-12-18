<?php

namespace DreamFactory\Core\Trino\Tests;

use DreamFactory\Core\Exceptions\ServiceUnavailableException;
use DreamFactory\Core\Trino\Database\Connectors\TrinoConnector;
use DreamFactory\Core\Trino\Models\TrinoConfig;
use Illuminate\Config\Repository;
use Illuminate\Container\Container;
use PHPUnit\Framework\TestCase;

/**
 * Trino driver and connection values while DF_SCRIPTING_DISABLE turns off all scripting.
 */
class DriverSettingTest extends TestCase
{
    /** @var Container|null */
    protected $previous;

    protected function setUp(): void
    {
        parent::setUp();

        $this->previous = Container::getInstance();
        $app = new Container();
        Container::setInstance($app);
        $app->instance('config', new Repository(['df' => ['scripting' => ['disable' => null]]]));
    }

    protected function tearDown(): void
    {
        Container::setInstance($this->previous);

        parent::tearDown();
    }

    protected function odbc(array $values)
    {
        return array_merge([
            'username'    => 'u',
            'password'    => 'p',
            'driver_path' => TrinoConnector::DRIVER_PATH,
            'host'        => 'trino.example.com',
            'port'        => '443',
        ], $values);
    }

    /**
     * Error of a connection attempt; none of these reach a Trino server.
     */
    protected function connectError(array $odbc)
    {
        try {
            (new TrinoConnector())->connect(['odbc' => $odbc]);
        } catch (\Throwable $ex) {
            return $ex;
        }
        $this->fail('connection did not fail');
    }

    public function testDriverAndValuesUnchangedUnlessAllScriptingIsDisabled()
    {
        foreach ([null, 'python'] as $setting) {
            config(['df.scripting.disable' => $setting]);
            TrinoConnector::checkConfig($this->odbc(['driver_path' => '/var/tmp/driver.so', 'host' => "h\nDriver=x"]));
            $model = new TrinoConfig($this->odbc(['driver_path' => '/var/tmp/driver.so']));
            $this->assertTrue($model->validate($model->getAttributes()));
        }
    }

    public function testInstalledDriverOrRegisteredNameWhenAllScriptingIsDisabled()
    {
        config(['df.scripting.disable' => 'all']);

        foreach ([TrinoConnector::DRIVER_PATH, 'Simba Trino ODBC Driver'] as $driver) {
            TrinoConnector::checkConfig($this->odbc(['driver_path' => $driver]));
            $model = new TrinoConfig($this->odbc(['driver_path' => $driver, 'host' => '{trino_host}']));
            $this->assertTrue($model->validate($model->getAttributes()));
        }

        $ex = $this->connectError($this->odbc(['driver_path' => '/var/tmp/driver.so']));
        $this->assertInstanceOf(ServiceUnavailableException::class, $ex);
        $this->assertStringStartsWith('An ODBC driver path other than ' . TrinoConnector::DRIVER_PATH, $ex->getMessage());

        $model = new TrinoConfig($this->odbc(['driver_path' => '/var/tmp/driver.so']));
        try {
            $model->validate($model->getAttributes());
            $this->fail('refused on save');
        } catch (ServiceUnavailableException $ex) {
            $this->assertSame(503, $ex->getStatusCode());
        }

        foreach (['host' => "h\nDriver=/var/tmp/driver.so", 'port' => "443\r\nDriver=x"] as $field => $value) {
            $ex = $this->connectError($this->odbc([$field => $value]));
            $this->assertInstanceOf(ServiceUnavailableException::class, $ex);
            $this->assertStringStartsWith("An ODBC connection value ($field)", $ex->getMessage());
        }
    }
}
