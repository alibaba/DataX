# DataX

DataX 是阿里巴巴集团内被广泛使用的离线数据同步工具/平台，实现包括 MySQL、SQL Server、Oracle、PostgreSQL、HDFS、Hive、HBase、OTS、ODPS 等各种异构数据源之间高效的数据同步功能。

# Features

DataX本身作为数据同步框架，将不同数据源的同步抽象为从源头数据源读取数据的Reader插件，以及向目标端写入数据的Writer插件，理论上DataX框架可以支持任意数据源类型的数据同步工作。同时DataX插件体系作为一套生态系统, 每接入一套新数据源该新加入的数据源即可实现和现有的数据源互通。

# System Requirements

- Linux 或 Windows
- [JDK(1.8以上，推荐1.8) ](http://www.oracle.com/technetwork/cn/java/javase/downloads/index.html) 
- 启动脚本：Linux/macOS 用 `bin/datax.sh`（bash），Windows 用 `bin\datax.bat`
  - 也可用 `bin/datax.py`（参数与上面相同），需本机 [Python](https://www.python.org/downloads/) 2 或 3；Windows 上需自行把 `python` 加入 PATH
- 从源码编译无需预装 Maven：仓库自带 Maven Wrapper（固定 Maven 3.9.9）。首次运行需要访问阿里云 Maven 镜像下载 Maven，Linux 需要 `curl` 或 `wget` 以及 `unzip`，Windows 需要 PowerShell。

# Quick Start

* 工具部署
  
  * 方法一、直接下载DataX工具包：[Releases](https://github.com/alibaba/DataX/releases) 页面的 `datax-v<版本>-<日期>.tar.gz`（完整版）或 `datax-lite-v<版本>-<日期>.tar.gz`（轻量版，区别见下文）

    文件名带版本号与发布日期，解压出来的目录是 `datax/`。老 Release 的资产名为 `datax.tar.gz`，包内结构相同。
    需要校验 sha256 时，直接在 Release 页面对应 asset 上查看/复制 GitHub 给出的 digest。
    
    下载后解压至本地某个目录，进入bin目录，即可运行同步作业：
    
    ``` shell
    $ cd  {YOUR_DATAX_HOME}/bin
    $ ./datax.sh {YOUR_JOB.json}            # Windows: datax.bat {YOUR_JOB.json}
    ```
    自检脚本（只做一次 stream 到 stream 的搬运，不连任何数据库，装好就能跑）：

    ``` shell
    $ {YOUR_DATAX_HOME}/bin/datax.sh {YOUR_DATAX_HOME}/job/job.json
    ```

    全部命令行选项见 [命令行参数](#命令行参数)，也可以直接 `bin/datax.sh --help`。

    查看当前是哪个版本：

    ``` shell
    $ {YOUR_DATAX_HOME}/bin/datax.sh --version
    DATAX-OPENSOURCE-3.0.2
    ```

  * 轻量版工具包 `datax-lite-v<版本>-<日期>.tar.gz`（可选）

    Releases 页面同时提供轻量版 `datax-lite-v<版本>-<日期>.tar.gz`（10 MB 量级，完整版 1 GB 量级）。
    它只打包 DataX 自身代码、启动器、Maven Wrapper 与无法从 Maven 仓库获取的
    内置驱动，**不打包引擎与插件的第三方依赖 jar**。

    **解压后直接跑作业即可，不需要任何额外步骤：**

    ``` shell
    $ cd  {YOUR_DATAX_HOME}/bin
    $ ./datax.sh {YOUR_JOB.json}            # Windows: datax.bat {YOUR_JOB.json}
    ```

    首次运行时，`bin/datax.sh`（Windows `bin\datax.bat`）会在启动 JVM 前自动调用 `mvnw`：先把引擎依赖
    下载到 `lib/`（任何作业都需要，含自检作业），再按【插件粒度】把作业用到的
    插件依赖下载到 `plugin/<reader|writer>/<插件>/libs/`
    （多版本驱动候选下载到 `ext_libs/`）。下载过的部分再次运行不再下载。

    适合：机器能访问 Maven 镜像（只用个别插件时收益最大）。
    不适合：离线/内网无法访问 Maven 仓库——请直接用完整版 `datax-v<版本>-<日期>.tar.gz`。

    运行要求（在完整版要求之外）：
    - **首次运行任何作业（含 stream→stream 自检）都需要联网**下载引擎依赖（~12 MB），
      默认从阿里云 Maven 镜像下载；企业内网可通过 `~/.m2/settings.xml` 配置镜像/代理（`mvnw` 会读取）。
    - 首次运行某插件时还需下载该插件的依赖。
    - Maven Wrapper 首次运行会下载 Maven 3.9.9（缓存到 `~/.m2/wrapper/dists/`），
      依赖 jar 缓存到 `~/.m2/repository/`，同一机器多个插件/作业共享。
    - 重型插件（hdfs/oss/hbase 等）依赖本身有数百 MB，首次运行仍需下载这些依赖；
      轻量版省的是「不用的插件」的体积。

    首次运行会看到类似提示（属正常现象，不是报错）：

    ``` shell
    [DataX] 引擎依赖下载中…
    [DataX] 引擎依赖就绪 (2.4s)
    [DataX] reader/mysqlreader 依赖下载中…
    [DataX] reader/mysqlreader 依赖就绪 (1.8s)
    ```

    Maven 的下载明细默认写到 `log/deps/*.log`，不刷屏；下载失败时会把日志末尾打出来并给出路径。
    想看实时明细，设 `DATAX_DEPS_VERBOSE=1`。

    说明：
    - `--version` 与 `-r/-w` 模板生成不需要联网（只读随包的自研 jar 与 json）。
    - 包内 `jars/` 目录与完整版同一约定：随包 jar（自研代码与无法从 Maven 仓库
      获取的内置驱动）单份存在这里，`lib/` 与各插件 `libs/` 里是同内容的硬链接，
      不用管它；内置驱动解压即就位，不需要也不会在运行时下载。
    - 升级 DataX 版本后依赖清单变化会自动重新下载；同一机器多个作业并发时只有一个进程下载，其余等待。
    - 下载只新增文件，不会删除你手动放进 `libs/` 的 jar。
    - （可选，不是必须步骤）不想在跑作业时等下载，可提前用 `--warmup` 预下载；
      不执行它，作业也会在首次运行时自动下载：

      ``` shell
      $ bin/datax.sh --warmup mysqlreader,mysqlwriter   # 引擎依赖 + 指定插件（逗号分隔）
      $ bin/datax.sh --warmup all                       # 引擎依赖 + 所有插件
      ```

      `--warmup` 先补齐引擎依赖，再逐个插件下载并汇总成功/跳过/失败；零第三方依赖的插件（如 streamreader）自动跳过。

  * 方法二、下载DataX源码，自己编译：[DataX源码](https://github.com/alibaba/DataX)
    
    (1)、下载DataX源码：
    
    ``` shell
    $ git clone https://github.com/alibaba/DataX.git
    ```
    
    (2)、在源码仓库根目录打包（Linux）：

    ```sh
    ./mvnw -U clean package assembly:assembly -DskipTests
    ```

    Windows（CMD 或 PowerShell）：

    ```bat
    .\mvnw.cmd -U clean package assembly:assembly -DskipTests
    ```

    注意不要用 `-Dmaven.test.skip=true` 代替 `-DskipTests`：前者连测试代码编译和
    common 模块 test-jar 的产出一起跳过，而 mysql/postgresql/ftp 等插件的 test
    依赖需要解析该 test-jar，会报 `Could not find artifact ... datax-common:jar:tests`。

    只跑单个模块的测试时请加 `-am`（如 `./mvnw -pl mysqlwriter -am test`）：
    公共测试设施（datax-common / plugin-rdbms-util 的 test-jar、datax-test-support）
    需要随 reactor 一起构建；不带 `-am` 时可能解析到本地仓库里陈旧的旧版本。

    如果检出的是不含 Wrapper 的旧 tag（例如 `datax_v202309`），请使用本机的 `mvn`，并参考该 tag 的构建说明。
    
    打包成功，日志显示如下：
    
    ``` 
    [INFO] BUILD SUCCESS
    [INFO] -----------------------------------------------------------------
    [INFO] Total time: 08:12 min
    [INFO] Finished at: 2015-12-13T16:26:48+08:00
    [INFO] Final Memory: 133M/960M
    [INFO] -----------------------------------------------------------------
    ```
    
    打包成功后的DataX包位于 {DataX_source_code_home}/target/datax/datax/ ，结构如下：
    
    ``` shell
    $ cd  {DataX_source_code_home}
    $ ls ./target/datax/datax/
    bin  conf  job  lib  license.txt  local_storage  NOTICE  plugin  script  tmp
    ```

    `log/`、`log_perf/` 不在构建产物里，第一次跑作业时由 logback 自动创建。
    从 Releases 下载的包还会多一个 `jars/` 目录，里面是各个插件共用的 jar，不用管它。

    如需自行构建轻量版（Release 上的 `datax-lite-v<版本>-<日期>.tar.gz`），在上面打包命令之后再运行：

    ```sh
    python3 scripts/build-lite.py
    ```

    产物为 `target/datax-lite.tar.gz`（本地构建默认不带版本号；发版时 workflow 传
    `--tarball-name datax-lite-v<版本>-<日期>.tar.gz`，包内根目录始终是 `datax/`）。
    脚本以全量包实际装配出的 libs/lib 为准生成
    依赖清单（`deps-pom.xml`），只把自研 jar、git 内置驱动（jars/ 单份 + 硬链接）与
    Maven Wrapper（bin/.mvn/ 下整体收敛）打进轻量包；引擎与插件的第三方依赖由运行时
    `bin/datax.sh`（或 `bin/datax.py`）调 `bin/.mvn/mvnw` 拉取。


* 配置示例：从stream读取数据并打印到控制台
  
  * 第一步、创建作业的配置文件（json格式）
    
    可以通过命令查看配置模板： {DATAX_HOME}/bin/datax.sh -r {YOUR_READER} -w {YOUR_WRITER}
    
    ``` shell
    $ cd  {YOUR_DATAX_HOME}/bin
    $ ./datax.sh -r streamreader -w streamwriter
    DataX (DATAX-OPENSOURCE-3.0.2), From Alibaba !
    Copyright (C) 2010-2027, Alibaba Group. All Rights Reserved.
    Please refer to the streamreader document:
        https://github.com/alibaba/DataX/blob/master/streamreader/doc/streamreader.md 
    
    Please refer to the streamwriter document:
         https://github.com/alibaba/DataX/blob/master/streamwriter/doc/streamwriter.md 
     
    Please save the following configuration as a json file and  use
         {DATAX_HOME}/bin/datax.sh {JSON_FILE_NAME}.json 
    to run the job.
    
    {
        "job": {
            "content": [
                {
                    "reader": {
                      "name": "streamreader",
                      "parameter": {
                        "column": [],
                        "sliceRecordCount": ""
                      }
                    },
                    "writer": {
                      "name": "streamwriter",
                      "parameter": {
                        "encoding": "",
                        "print": true
                      }
                    }
                }
            ],
            "setting": {
                "speed": {
                    "channel": ""
                }
            }
        }
    }
    ```
    
    根据模板配置json如下：
    
    ``` json
    {
      "job": {
        "content": [
          {
            "reader": {
              "name": "streamreader",
              "parameter": {
                "sliceRecordCount": 10,
                "column": [
                  {
                    "type": "long",
                    "value": "10"
                  },
                  {
                    "type": "string",
                    "value": "hello，你好，世界-DataX"
                  }
                ]
              }
            },
            "writer": {
              "name": "streamwriter",
              "parameter": {
                "encoding": "UTF-8",
                "print": true
              }
            }
          }
        ],
        "setting": {
          "speed": {
            "channel": 5
           }
        }
      }
    }
    ```
    
  * 第二步：启动DataX
    
    ``` shell
    $ cd {YOUR_DATAX_DIR_BIN}
    $ ./datax.sh ./stream2stream.json 
    ```
    
    同步结束，显示日志如下：
    
    ``` shell
    ...
    2015-12-17 11:20:25.263 [job-0] INFO  JobContainer - 
    任务启动时刻                    : 2015-12-17 11:20:15
    任务结束时刻                    : 2015-12-17 11:20:25
    任务总计耗时                    :                 10s
    任务平均流量                    :              205B/s
    记录写入速度                    :              5rec/s
    读出记录总数                    :                  50
    读写失败总数                    :                   0
    ```

# 限速配置

DataX 的限速只在 `job.setting.speed` 一处配置，**无需**再配 `core.transport.channel.speed.*`（该单通道限速键已移除）。

```json
"setting": {
  "speed": {
    "channel": 5,
    "byte": 1048576,
    "record": 10000
  }
}
```

| 键 | 含义 | 是否必须 | 默认 |
|------|------|----------|--------|
| `channel` | 并发通道数 | 否 | `1` |
| `byte` | 作业**总**字节限速，单位 byte/s，`>0` 即生效 | 否 | 不限 |
| `record` | 作业**总**记录限速，单位 条/s，`>0` 即生效 | 否 | 不限 |

要点：

- **总量语义**：`byte`/`record` 是整个作业的总限速，框架按 `channel` 数均分到每个通道（单通道 = 总量 / 通道数）。`channel` 越多并发越高，但总速率仍不超过设定值。
- **生效条件**：`byte`/`record` 设为正数即生效（与旧版一致）；不设置或设为 `-1`/`0` 则不限速。
- **精确限速**：采用漏桶算法，按最长 1 分钟窗口核算，平均速率不超过设定值（首批即被限速，无初始突发）；单次休眠有上限，大批次也不会让任务长时间无响应（假死）。
- `byte` 与 `record` 可同时设置，两维各自生效、取较严者。
- `byte` 按记录字节数估算（字符串按字符数计），是近似字节量。

示例：

- 只限总字节速率 1 MiB/s（单通道）：
  ```json
  "speed": { "byte": 1048576 }
  ```
- 限总记录速率 500 条/s：
  ```json
  "speed": { "record": 500 }
  ```
- 总字节 10 MiB/s + 5 通道并发：
  ```json
  "speed": { "byte": 10485760, "channel": 5 }
  ```
- 只要并发、不限速：
  ```json
  "speed": { "channel": 5 }
  ```

> 旧版的 `core.transport.channel.speed.byte/record`（单通道限速）已废弃且不再生效；若 job 里仍写了这些键，启动日志会 WARN 提示迁移到上面的 `job.setting.speed` 配置。

> 提示：限速在记录推入通道后核算。默认批量（`core.transport.exchanger.bufferSize`=32）下平均速率不超过设定值；若单批记录数远大于限速值，大批次可能短暂超出设定值（但不会长时间休眠）。

# 命令行参数

下面的选项对三个入口都适用：Linux/macOS 用 `bin/datax.sh`，Windows 用 `bin\datax.bat`，也可用 `bin/datax.py`（需本机 Python 2/3）。
随时可以自查：

``` shell
$ {YOUR_DATAX_HOME}/bin/datax.sh --help
```

基本形式（job 可以是本地路径，也可以是 `http://` / `https://` URL）：

``` shell
$ bin/datax.sh [选项] {JOB.json | http://host/JOB.json}
```

## 选项一览

| 选项 | 短写 | 取值 | 默认值 | 说明 |
|---|---|---|---|---|
| `--jvm` | `-j` | JVM 参数串 | `-Xms1g -Xmx1g` | 追加/覆盖 JVM 参数，如堆大小、GC、`-D` 系统属性。可重复给，按出现顺序拼接；用户值排在默认值之后，同名参数以最后一个为准 |
| `--params` | `-p` | `-D<key>=<value>` 串 | 无 | 给 job 里的 `${key}` 传值，见下文「变量替换」。可重复给，按出现顺序拼接。只支持 `-D`，其它内容会告警并忽略 |
| `--mode` | `-m` | `standalone` / `local` / `distribute` | `standalone` | 开源版只实现单进程执行，三个取值实际都按 standalone 跑 |
| `--jobid` | 无 | 作业唯一 id | `-1` | 作业标识，会出现在日志与统计里 |
| `--warmup` | 无 | `all` 或逗号分隔的插件名 | 无 | 只预下载依赖、不跑作业（轻量版用）。详见 Quick Start 的轻量版说明 |
| `--reader` | `-r` | reader 插件名 | 无 | 与 `-w` 同时给出时，打印该组合的 job 配置模板后退出 |
| `--writer` | `-w` | writer 插件名 | 无 | 同上 |
| `--loglevel` | 无 | `debug` / `info` / `warn` / `error` / `all` 等 | `info` | 控制台与日志文件的级别 |
| `--debug` | `-d` | 无 | 关闭 | 开启远程调试：JVM 监听 `9999` 端口，**等待调试器接入后才开始执行**（终端会显示 `Listening for transport dt_socket at address: 9999`） |
| `--version` | `-V` | 无 | — | 只打印一行版本号（如 `DATAX-OPENSOURCE-3.0.7`）后退出，便于脚本取值 |
| `--help` | `-h` | 无 | — | 打印帮助后退出 |

## 变量替换：`-p` 配合 job 里的 `${key}`

job 配置里用 `${key}` 占位，运行时用 `-p` 传值，同一份 job 就能跑不同表/不同条件：

``` json
"querySql": ["select * from ${tableName} where dt = '${dt}'"]
```

``` shell
$ bin/datax.sh -p"-DtableName=orders -Ddt=2026-12-16" ./job.json
```

- 值里的空格、单引号原样保留，适合整条 SQL 作为参数：`-p"-Dsql=select * from t where name = 'a b'"`。
- 多个参数写在同一个 `-p` 里用空格分隔，也可以重复给 `-p`，两种写法等价：

  ``` shell
  $ bin/datax.sh -p"-DtableName=orders -Ddt=2026-12-16" ./job.json
  $ bin/datax.sh -p"-DtableName=orders" -p"-Ddt=2026-12-16" ./job.json
  ```
- 未提供值的 `${key}` 保持原样，不会被替换成空串。
- 替换在 JSON 解析之前完成，因此 `"channel": ${n}` 这类写法也可以（`-p"-Dn=4"`）。
- `-p` 只接受 `-D<key>=<value>`；写成 `-p"-Xmx4g"` 会提示「JVM 参数请用 -j」并忽略。

## 常用组合

``` shell
# 调堆（默认 1g，用户值覆盖默认值）
$ bin/datax.sh -j "-Xms4g -Xmx4g" ./job.json

# 打开 debug 日志
$ bin/datax.sh --loglevel debug ./job.json

# 生成 job 模板
$ bin/datax.sh -r streamreader -w streamwriter

# 远程调试：先在 IDE 里连上 9999 端口，作业才会开始执行
$ bin/datax.sh -d ./job.json

# 作业放在 HTTP 服务上
$ bin/datax.sh https://config.internal/jobs/orders.json
```

## 写法与退出码

- 取值选项支持三种写法：`-p "-Dk=v"`、`-p"-Dk=v"`（粘连）、`--params="-Dk=v"`，可以混用。
- 布尔短选项可以合写，如 `-dV`；`--` 之后的内容一律当作位置参数。
- 长选项不支持缩写（`--vers` 会报错），避免与脚本的参数提取产生歧义。
- 退出码：`0` 成功；`2` 参数用法错误；`255` 启动阶段失败（如依赖下载失败、缺少引擎 jar）；
  作业本身的失败沿用 DataX 引擎的退出码（常见为 `1`）；被 `Ctrl-C` 等信号终止为 `143`。
- 轻量版首次运行会下载依赖，Maven 明细写在 `log/deps/*.log`；想看实时输出设 `DATAX_DEPS_VERBOSE=1`。

# 日志语言 / Log language

DataX 的日志与错误提示默认是中文（`zh_CN`）。如果希望输出英文，任选一种方式：

**方式一：启动时加系统属性**（推荐，不用改 job.json）

``` shell
$ bin/datax.sh --jvm="-Ddatax.locale=en_US" ./your_job.json
```

**方式二：在 job.json 里配置**

``` json
{
    "common": {
        "column": {
            "locale": "en_US"
        }
    },
    "job": { ... }
}
```

两者的优先级是 `-Ddatax.locale` > `job.json` 里的 `common.column.locale` > 内置默认 `zh_CN`。

可用的 locale 取决于各模块的 `LocalStrings_*.properties` 资源。框架层目前提供
`en_US` / `zh_CN` / `zh_HK` / `zh_TW` 四种。

查找遵循 Java `ResourceBundle` 的标准规则：先找完全匹配的 `LocalStrings_<locale>.properties`，
找不到再退到不带 locale 的基础 `LocalStrings.properties`。仓库里没有 `LocalStrings_zh.properties`
这类只带语言的资源，所以 `zh_TW` 没有时不会自动退到 `zh_CN`。

> 注：部分插件（如 `hdfsreader`、`mysqlreader` 等）的错误码描述尚未接入 i18n，
> 这些提示在任何 locale 下都是中文。
