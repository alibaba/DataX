# DataX

DataX 是阿里巴巴集团内被广泛使用的离线数据同步工具/平台，实现包括 MySQL、SQL Server、Oracle、PostgreSQL、HDFS、Hive、HBase、OTS、ODPS 等各种异构数据源之间高效的数据同步功能。

# Features

DataX本身作为数据同步框架，将不同数据源的同步抽象为从源头数据源读取数据的Reader插件，以及向目标端写入数据的Writer插件，理论上DataX框架可以支持任意数据源类型的数据同步工作。同时DataX插件体系作为一套生态系统, 每接入一套新数据源该新加入的数据源即可实现和现有的数据源互通。

# System Requirements

- Linux 或 Windows
- [JDK(1.8以上，推荐1.8) ](http://www.oracle.com/technetwork/cn/java/javase/downloads/index.html) 
- [Python(2或3都可以) ](https://www.python.org/downloads/)
  - Windows 上需自行把 `python` 加入 PATH；`bin/datax.py` 在 Python 2 和 3 下行为一致
  - 尚未提供 `datax.sh` / `datax.bat` 包装脚本（见 [#2437](https://github.com/alibaba/DataX/issues/2437)）
- [Apache Maven 3.x](https://maven.apache.org/download.cgi) (Compile DataX)

# Quick Start

* 工具部署
  
  * 方法一、直接下载DataX工具包：[Releases](https://github.com/alibaba/DataX/releases) 页面的 `datax.tar.gz`
    （历史版本仍可从 `https://datax-opensource.oss-cn-hangzhou.aliyuncs.com/<版本目录>/datax.tar.gz` 获取）
    
    下载后解压至本地某个目录，进入bin目录，即可运行同步作业：
    
    ``` shell
    $ cd  {YOUR_DATAX_HOME}/bin
    $ python datax.py {YOUR_JOB.json}
    ```
    自检脚本（只做一次 stream 到 stream 的搬运，不连任何数据库，装好就能跑）：

    ``` shell
    $ python {YOUR_DATAX_HOME}/bin/datax.py {YOUR_DATAX_HOME}/job/job.json
    ```

    查看当前是哪个版本：

    ``` shell
    $ python {YOUR_DATAX_HOME}/bin/datax.py --version
    DATAX-OPENSOURCE-3.0.2
    ```
  * 方法二、下载DataX源码，自己编译：[DataX源码](https://github.com/alibaba/DataX)
    
    (1)、下载DataX源码：
    
    ``` shell
    $ git clone git@github.com:alibaba/DataX.git
    ```
    
    (2)、通过maven打包：
    
    ``` shell
    $ cd  {DataX_source_code_home}
    $ mvn -U clean package assembly:assembly -Dmaven.test.skip=true
    ```
    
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
    bin  conf  job  lib  license.txt  log  log_perf  NOTICE  plugin  script  tmp
    ```

    从 Releases 下载的包还会多一个 `jars/` 目录，里面是各个插件共用的 jar，不用管它。


* 配置示例：从stream读取数据并打印到控制台
  
  * 第一步、创建作业的配置文件（json格式）
    
    可以通过命令查看配置模板： python datax.py -r {YOUR_READER} -w {YOUR_WRITER}
    
    ``` shell
    $ cd  {YOUR_DATAX_HOME}/bin
    $  python datax.py -r streamreader -w streamwriter
    DataX (DATAX-OPENSOURCE-3.0.2), From Alibaba !
    Copyright (C) 2010-2015, Alibaba Group. All Rights Reserved.
    Please refer to the streamreader document:
        https://github.com/alibaba/DataX/blob/master/streamreader/doc/streamreader.md 
    
    Please refer to the streamwriter document:
         https://github.com/alibaba/DataX/blob/master/streamwriter/doc/streamwriter.md 
     
    Please save the following configuration as a json file and  use
         python {DATAX_HOME}/bin/datax.py {JSON_FILE_NAME}.json 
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
    #stream2stream.json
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
    $ python datax.py ./stream2stream.json 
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

# 日志语言 / Log language

DataX 的日志与错误提示默认是中文（`zh_CN`）。如果希望输出英文，任选一种方式：

**方式一：启动时加系统属性**（推荐，不用改 job.json）

``` shell
$ python datax.py --jvm="-Ddatax.locale=en_US" ./your_job.json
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

可用的 locale 取决于各模块的 `LocalStrings_*.properties` 资源，目前框架层提供
`en_US` / `ja_JP` / `zh_CN` / `zh_HK` / `zh_TW`；插件未提供对应 locale 时会逐级回退
（例如 `zh_TW` → `zh_HK` → `zh_CN` → 基础 `LocalStrings.properties`）。

> 注：部分插件（如 `hdfsreader`、`mysqlreader` 等）的错误码描述尚未接入 i18n，
> 这些提示在任何 locale 下都是中文。

# Contact us

Google Groups: [DataX-user](https://github.com/alibaba/DataX)




