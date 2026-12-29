![Datax-logo](images/DataX-logo.jpg)

# DataX

[![Leaderboard](https://img.shields.io/badge/DataX-%E6%9F%A5%E7%9C%8B%E8%B4%A1%E7%8C%AE%E6%8E%92%E8%A1%8C%E6%A6%9C-orange)](https://opensource.alibaba.com/contribution_leaderboard/details?projectValue=datax)

DataX 是阿里云 [DataWorks数据集成](https://www.aliyun.com/product/bigdata/ide) 的开源版本，在阿里巴巴集团内被广泛使用的离线数据同步工具/平台。DataX 实现了包括 MySQL、Oracle、OceanBase、SqlServer、Postgre、HDFS、Hive、ADS、HBase、TableStore(OTS)、MaxCompute(ODPS)、Hologres、DRDS, databend 等各种异构数据源之间高效的数据同步功能。

# DataX 商业版本
阿里云DataWorks数据集成是DataX团队在阿里云上的商业化产品，致力于提供复杂网络环境下、丰富的异构数据源之间高速稳定的数据移动能力，以及繁杂业务背景下的数据同步解决方案。目前已经支持云上近3000家客户，单日同步数据超过3万亿条。DataWorks数据集成目前支持离线50+种数据源，可以进行整库迁移、批量上云、增量同步、分库分表等各类同步解决方案。2020年更新实时同步能力，支持10+种数据源的读写任意组合。提供MySQL，Oracle等多种数据源到阿里云MaxCompute，Hologres等大数据引擎的一键全增量同步解决方案。

商业版本参见：  https://www.aliyun.com/product/bigdata/ide


# Features

DataX本身作为数据同步框架，将不同数据源的同步抽象为从源头数据源读取数据的Reader插件，以及向目标端写入数据的Writer插件，理论上DataX框架可以支持任意数据源类型的数据同步工作。同时DataX插件体系作为一套生态系统, 每接入一套新数据源该新加入的数据源即可实现和现有的数据源互通。


# DataX详细介绍

##### 请参考：[DataX-Introduction](introduction.md)


# Quick Start

##### Download：[Releases](https://github.com/alibaba/DataX/releases) 页面下载最新发行包

- `datax-v<版本>-<日期>.tar.gz`（完整版，1 GB 量级）：含全部插件的所有依赖，解压即用，适合离线/内网环境。
- `datax-lite-v<版本>-<日期>.tar.gz`（轻量版，10 MB 量级）：只含 DataX 自身代码、启动器与无法从 Maven 仓库获取的内置驱动，解压后直接跑作业；引擎与插件的第三方依赖在首次运行时自动下载（首次运行需联网，含自检作业；如需提前拉好，可选用 `bin/datax.sh --warmup all`）。适合能访问 Maven 镜像的环境。详见 [Quick Start](userGuid.md)。

两种包解压后的目录都是 `datax/`（文件名带版本号，解压目录不带）；校验用的 sha256 直接在 Release 页面 asset 上查看/复制。
启动：Linux/macOS 用 `bin/datax.sh`，Windows 用 `bin\datax.bat`；也可用 `bin/datax.py`（需本机 Python 2/3）。三个入口的参数相同。

从源码构建时推荐使用 JDK 8，运行时支持 JDK 8~JDK 21。在仓库根目录运行 `./mvnw`（Windows 用 `.\mvnw.cmd`），无需预装 Maven。
Wrapper 首次运行会下载固定版本 Maven 3.9.9，校验后缓存在 `~/.m2/wrapper/dists/`。
已安装 Maven 3.9.x 时，也可以用 `mvn` 执行相同的构建命令；检出不含 Wrapper 的旧 tag（如 `datax_v202309`）时，用本机 `mvn` 构建。


# Support Data Channels 

DataX目前已经有了比较全面的插件体系，主流的RDBMS数据库、NOSQL、大数据计算系统都已经接入，目前支持数据如下：

| 类型               | 数据源                          | Reader(读) | Writer(写) |                                                                                                                       文档                                                                                                                       |
|--------------|---------------------------|:---------:|:---------:|:----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------:|
| RDBMS 关系型数据库 | MySQL                           |     √      |     √      |                                       [读](mysqlreader/doc/mysqlreader.md) 、[写](mysqlwriter/doc/mysqlwriter.md)                                       |
|                    | MariaDB                         |     √      |     √      |                                       [读](mariadbreader/doc/mariadbreader.md) 、[写](mariadbwriter/doc/mariadbwriter.md)                                       |
|                    | Oracle                          |     √      |     √      |                                     [读](oraclereader/doc/oraclereader.md) 、[写](oraclewriter/doc/oraclewriter.md)                                     |
|                    | OceanBase                       |     √      |     √      | [读](oceanbasev10reader/doc/oceanbasev10reader.md) 、[写](oceanbasev10writer/doc/oceanbasev10writer.md) |
|                    | SQLServer                       |     √      |     √      |                               [读](sqlserverreader/doc/sqlserverreader.md) 、[写](sqlserverwriter/doc/sqlserverwriter.md)                               |
|                    | PostgreSQL                      |     √      |     √      |                             [读](postgresqlreader/doc/postgresqlreader.md) 、[写](postgresqlwriter/doc/postgresqlwriter.md)                             |
|                    | PolarDB PostgreSQL版（兼容Oracle） |     √      |     √      | [读](polardboreader/doc/polardboreader.md) 、[写](polardbowriter/doc/polardbowriter.md) |
|                    | DRDS                            |     √      |     √      |                                         [读](drdsreader/doc/drdsreader.md) 、[写](drdswriter/doc/drdswriter.md)                                         |
|                   | Kingbase                       |     √      |     √      | [读](kingbaseesreader/doc/kingbaseesreader.md) 、[写](kingbaseeswriter/doc/kingbaseeswriter.md) |
|                   | YashanDB                       |     √      |     √      | [读](yashandbreader/doc/yashandbreader.md) 、[写](yashandbwriter/doc/yashandbwriter.md) |
|                    | 通用RDBMS(支持所有关系型数据库) |     √      |     √      |                                       [读](rdbmsreader/doc/rdbmsreader.md) 、[写](rdbmswriter/doc/rdbmswriter.md)                                       |
|                   | GaussDB                        |     √      |     √      | [读](gaussdbreader/doc/gaussdbreader.md) 、[写](gaussdbwriter/doc/gaussdbwriter.md) |
|                   | Sybase                         |     √      |     √      | [读](sybasereader/doc/sybasereader.md) 、[写](sybasewriter/doc/sybasewriter.md) |
|                   | SQLite                         |     √      |     √      | [读](sqlitereader/doc/sqlitereader.md) 、[写](sqlitewriter/doc/sqlitewriter.md) |
|                   | DuckDB                         |     √      |     √      | [读](duckdbreader/doc/duckdbreader.md) 、[写](duckdbwriter/doc/duckdbwriter.md) |
|                   | Oscar                          |            |     √      | [写](oscarwriter/doc/oscarwriter.md) |
| 阿里云数仓数据存储 | ODPS                            |     √      |     √      |                                         [读](odpsreader/doc/odpsreader.md) 、[写](odpswriter/doc/odpswriter.md)                                         |
|                    | ADB                             |            |     √      |                                                                             [写](adbmysqlwriter/doc/adbmysqlwriter.md)                                                                             |
|                    | ADS                             |            |     √      |                                                                                  [写](adswriter/doc/adswriter.md)                                                                                  |
|                    | OSS                             |     √      |     √      |                                           [读](ossreader/doc/ossreader.md) 、[写](osswriter/doc/osswriter.md)                                           |
|                    | OCS                             |            |     √      |                                                                                  [写](ocswriter/doc/ocswriter.md)                                                                                  |
|                    | Hologres                        |            |     √      |                                                                         [写](hologresjdbcwriter/doc/hologresjdbcwriter.md)                                                                         |
|                   | AnalyticDB For PostgreSQL      |            |     √      | [写](adbpgwriter/doc/adbpgwriter.md) |
| 阿里云中间件           | datahub                        |     √      |     √      | [读](datahubreader/doc/datahubreader.md) 、[写](datahubwriter/doc/datahubwriter.md) |
|                   | SLS                            |     √      |     √      | [读](loghubreader/doc/loghubreader.md) 、[写](loghubwriter/doc/loghubwriter.md) |
| 图数据库           | 阿里云 GDB                      |     √      |     √      |                                           [读](gdbreader/doc/gdbreader.md) 、[写](gdbwriter/doc/gdbwriter.md)                                           |
|                    | Neo4j                           |            |     √      |                                                                                [写](neo4jwriter/doc/neo4jwriter.md)                                                                                |
| NoSQL数据存储      | OTS                             |     √      |     √      |                                           [读](otsreader/doc/otsreader.md) 、[写](otswriter/doc/otswriter.md)                                           |
|                    | Hbase0.94                       |     √      |     √      |                               [读](hbase094xreader/doc/hbase094xreader.md) 、[写](hbase094xwriter/doc/hbase094xwriter.md)                               |
|                    | Hbase1.1                        |     √      |     √      |                                 [读](hbase11xreader/doc/hbase11xreader.md) 、[写](hbase11xwriter/doc/hbase11xwriter.md)                                 |
|                    | Phoenix4.x                      |     √      |     √      |                           [读](hbase11xsqlreader/doc/hbase11xsqlreader.md) 、[写](hbase11xsqlwriter/doc/hbase11xsqlwriter.md)                           |
|                    | Phoenix5.x                      |     √      |     √      |                           [读](hbase20xsqlreader/doc/hbase20xsqlreader.md) 、[写](hbase20xsqlwriter/doc/hbase20xsqlwriter.md)                           |
|                    | MongoDB                         |     √      |     √      |                                   [读](mongodbreader/doc/mongodbreader.md) 、[写](mongodbwriter/doc/mongodbwriter.md)                                   |
|                    | Cassandra                       |     √      |     √      |                               [读](cassandrareader/doc/cassandrareader.md) 、[写](cassandrawriter/doc/cassandrawriter.md)                               |
|                   | OceanBase HBase                |     √      |     √      | [读](obhbasereader/doc/obhbasereader.md) 、[写](obhbasewriter/doc/obhbasewriter.md) |
|                   | OTS Stream                     |     √      |            | [读](otsstreamreader/doc/otsstreamreader.md) |
|                   | Milvus                         |            |     √      | [写](milvuswriter/doc/milvuswriter.md) |
| 数仓数据存储           | StarRocks                      |     √      |     √      | [读](starrocksreader/doc/starrocksreader.md) 、[写](starrockswriter/doc/starrockswriter.md) |
|                   | ApacheDoris                    |     √      |     √      | [读](dorisreader/doc/dorisreader.md) 、[写](doriswriter/doc/doriswriter.md) |
|                    | ClickHouse                      |     √      |     √      |                              [读](clickhousereader/doc/clickhousereader.md) 、[写](clickhousewriter/doc/clickhousewriter.md)                               |
|                    | Databend                        |            |     √      |                                                                             [写](databendwriter/doc/databendwriter.md)                                                                             |
|                    | Hive                            |     √      |     √      |                                         [读](hdfsreader/doc/hdfsreader.md) 、[写](hdfswriter/doc/hdfswriter.md)                                         |
|                   | Paimon                         |            |     √      | [写](paimonwriter/doc/paimonwriter.md) |
|                   | kudu                           |            |     √      | [写](kuduwriter/doc/kuduwriter.md) |
|                    | selectdb                        |            |     √      |                                                                             [写](selectdbwriter/doc/selectdbwriter.md)                                                                             |
| 无结构化数据存储   | TxtFile                         |     √      |     √      |                                   [读](txtfilereader/doc/txtfilereader.md) 、[写](txtfilewriter/doc/txtfilewriter.md)                                   |
|                    | HTTP JSON API                   |     √      |            | [读](httpreader/doc/httpreader.md) |
|                    | FTP                             |     √      |     √      |                                           [读](ftpreader/doc/ftpreader.md) 、[写](ftpwriter/doc/ftpwriter.md)                                           |
|                    | HDFS                            |     √      |     √      |                                         [读](hdfsreader/doc/hdfsreader.md) 、[写](hdfswriter/doc/hdfswriter.md)                                         |
|                    | Elasticsearch                   |            |     √      |                                                                        [写](elasticsearchwriter/doc/elasticsearchwriter.md)                                                                        |
| 时间序列数据库     | OpenTSDB                        |     √      |            |                                                                             [读](opentsdbreader/doc/opentsdbreader.md)                                                                             |
|                    | TSDB                            |     √      |     √      |                                       [读](tsdbreader/doc/tsdbreader.md) 、[写](tsdbwriter/doc/tsdbhttpwriter.md)                                       |
|                    | TDengine                        |     √      |     √      |                              [读](tdenginereader/doc/tdenginereader-CN.md) 、[写](tdenginewriter/doc/tdenginewriter-CN.md)                              |
|                   | IoTDB                          |     √      |     √      | [读](iotdbreader/doc/iotdbreader-CN.md) 、[写](iotdbwriter/doc/iotdbwriter-CN.md) |

# 阿里云DataWorks数据集成

目前DataX的已有能力已经全部融和进阿里云的数据集成，并且比DataX更加高效、安全，同时数据集成具备DataX不具备的其它高级特性和功能。可以理解为数据集成是DataX的全面升级的商业化版本，为企业可以提供稳定、可靠、安全的数据传输服务。与DataX相比，数据集成主要有以下几大突出特点：

支持实时同步：

- 功能简介：https://help.aliyun.com/document_detail/181912.html
- 支持的数据源：https://help.aliyun.com/document_detail/146778.html
- 支持数据处理：https://help.aliyun.com/document_detail/146777.html

离线同步数据源种类大幅度扩充：

- 新增比如：Kafka、MetaQ、SAPHANA 等等，持续扩充中
- 离线同步支持的数据源：https://help.aliyun.com/document_detail/137670.html
- 具备同步解决方案：
    - 解决方案系统：https://help.aliyun.com/document_detail/171765.html
    - 一键全增量：https://help.aliyun.com/document_detail/175676.html
    - 整库迁移：https://help.aliyun.com/document_detail/137809.html
    - 批量上云：https://help.aliyun.com/document_detail/146671.html
    - 更新更多能力请访问：https://help.aliyun.com/document_detail/137663.html

# 我要开发新的插件

请点击：[DataX插件开发宝典](dataxPluginDev.md)

# 项目成员

核心Contributions: [开源社区](https://github.com/alibaba/DataX/graphs/contributors?from=2015-01-01T16%3A00%3A00.000Z)、言柏、枕水、秋奇、青砾、一斅、云时

感谢天烬、光戈、祁然、巴真、静行对DataX做出的贡献。

# License

This software is free to use under the Apache License [Apache license](license.txt).

# 反馈

请及时提出 issue 给我们：[DataxIssue](https://github.com/alibaba/DataX/issues)

# 开源版DataX企业用户

![DataX企业用户](images/datax-enterprise-users.jpg)


用户咨询支持：

钉钉群目前暂时受到了一些管控策略影响，建议大家有问题优先在这里提交问题 Issue，DataX研发和社区会定期回答Issue中的问题，知识库丰富后也能帮助到后来的使用者。
