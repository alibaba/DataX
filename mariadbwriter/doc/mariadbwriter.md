# MariadbWriter 插件文档

## 1 快速介绍

MariadbWriter 插件实现了写入数据到 MariaDB 目的表的功能。MariaDB 使用 MySQL 协议，本插件底层**复用与 [mysqlwriter](../../mysqlwriter/doc/mysqlwriter.md) 相同的通用 RDBMS 写入实现**（`plugin-rdbms-util`），`writeMode`、批量提交、`preSql`/`postSql`、`session` 与 mysqlwriter 一致。

与 mysqlwriter 的区别只有两点：

1. **使用 MariaDB 官方驱动 `mariadb-java-client`**（mysqlwriter 用的是 MySQL Connector/J），并支持 `driverVersion` 多版本选择；
2. **jdbcUrl 推荐写 `jdbc:mariadb://`**（mariadb-java-client 3.x 起不再接受 `jdbc:mysql://` 前缀；本插件对 `jdbc:mysql://` 做了兼容改写，两种写法都能用）。

## 2 配置样例

```json
{
    "job": {
        "setting": {
            "speed": {
                "channel": 3
            }
        },
        "content": [
            {
                "reader": { },
                "writer": {
                    "name": "mariadbwriter",
                    "parameter": {
                        "username": "root",
                        "password": "root",
                        "writeMode": "insert",
                        "column": ["id", "name"],
                        "preSql": ["delete from @table"],
                        "connection": [
                            {
                                "table": ["table"],
                                "jdbcUrl": "jdbc:mariadb://127.0.0.1:3306/database"
                            }
                        ]
                    }
                }
            }
        ]
    }
}
```

## 3 参数说明

除下列两项外，所有参数（`username` / `password` / `writeMode` / `column` / `preSql` / `postSql` / `session` / `batchSize` 等）与 [mysqlwriter](../../mysqlwriter/doc/mysqlwriter.md) 完全一致，此处不再重复。

### 3.1 jdbcUrl

* 推荐 `jdbc:mariadb://host:port/database`；写 `jdbc:mysql://host:port/database` 也可以（插件会自动改写前缀）。
* 注意 writer 的 `jdbcUrl` 是**字符串**（reader 侧是数组），与 mysqlwriter 相同。

### 3.2 driverVersion

* 描述：选择 MariaDB 官方驱动 `mariadb-java-client` 的版本。插件随包携带多个候选版本（`ext_libs/` 下），运行时按此配置加载。
* 必选：否
* 默认值：`3.5.11`（Java 8 兼容的最新稳定版；驱动 4.0.0 起要求 Java 17，DataX 基线是 JDK 8，故未收录）
* 随包候选：`1.8.0`（1.x 系列末版）、`2.7.15`（2.x 系列末版）、`3.0.11`（3.0 系列末版）、`3.5.11`（默认）
* 也可以自行往插件目录 `ext_libs/` 补充其他版本：单文件按 `mariadb-java-client-<版本>.jar.candidate` 命名，或以版本号为目录名放入该版本全部 jar，然后在作业里指定 `"driverVersion": "<版本>"`。

### 3.3 writeMode

* `insert` / `replace` / `update` 与 mysqlwriter 相同；`update` 生成 `INSERT ... ON DUPLICATE KEY UPDATE`，MariaDB 同样支持。

### 3.4 session

* 与 mysqlwriter 相同：连接建立后依次执行的会话级 SQL（JSON 数组，如 `["set session time_zone='+08:00'"]`），对写入连接生效（含批量写入与断线重连后的重建连接）。
* 注意：`preSql`/`postSql` 在独立连接上执行（与 mysqlwriter 同口径），不在 session 修改过的连接上；需要会话属性影响写入行为时，以写入连接为准。

## 4 功能限制

与 mysqlwriter 一致：目的表需可写（主库）。插件默认追加 `rewriteBatchedStatements=true` 等连接参数以启用批量重写（用户已在 jdbcUrl 里配置的同名属性优先），实测 mariadb-java-client 1.8.0 / 2.7.15 / 3.0.11 / 3.5.11 均支持。

## 5 FAQ

**Q：和 mysqlwriter 什么关系？已有 mysqlwriter 作业要迁移吗？**

MariaDB 兼容 MySQL 协议，用 mysqlwriter 也能写入 MariaDB，已有作业不需要迁移。mariadbwriter 提供 MariaDB 官方驱动与独立的插件入口；两者的写入实现同源（plugin-rdbms-util）。

**Q：`driverVersion` 配了不存在/未携带的版本会怎样？**

会报依赖加载错误（提示在 `ext_libs` 下找不到对应版本），按提示补充 jar 或改回候选版本即可。