# df-trino
DreamFactory Trino support.

### Turning off all scripting

With `DF_SCRIPTING_DISABLE=all` (or `true`, `1`, `yes`, `on`), the ODBC driver path must be the installed Simba driver
(`/opt/simba/trinoodbc/lib/64/libtrinoodbc_sb64.so`) or the name of a driver registered with the ODBC driver manager,
and host and port must not contain `;`, `{`, `}` or line breaks. This is checked when the configuration is saved and
when the service connects, and answers 503. With the setting unset, or naming only some engines, the service works as
before.

### Available Guides

- [Enabling Simba Trino ODBC for Linux Installers](https://github.com/dreamfactorysoftware/dreamfactory/blob/develop/installers/README.markdown#enabling-simba-trino-odbc)
- [Adding Simba Trino ODBC Driver to a Docker Environment](https://github.com/dreamfactorysoftware/df-docker/blob/develop/additional_guidelines/simba_trino_odbc_docker_installation.md)  
- [Simba Trino ODBC Driver Installation Guide for Windows](./additional_guidelines/trino_odbc_drivers_installation/simba_trino_odbc_windows_installation.md)  