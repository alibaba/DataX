#!/usr/bin/env python
# -*- coding:utf-8 -*-

import codecs
import hashlib
import json
import os
import platform
import re
import signal
import socket
import subprocess
import sys
import time
import zipfile
from optparse import OptionGroup
from optparse import OptionParser

# 保留：历史脚本/用户自建封装可能引用了这个名字。当前实现已不再依赖分支。
ispy2 = sys.version_info.major == 2

def isWindows():
    return platform.system() == 'Windows'


DATAX_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def resolveDataxVersion():
    """构建期由 maven 资源过滤把 ${datax.version} 写进 core 的
    LocalStrings.properties，运行时从 datax-core-*.jar 里读回来，
    这样发版号与用户看到的横幅始终一致；读不到就退回历史上一直用的 3.0。

    不引 ConfigParser：该文件没有 [section] 头，且含大量 \\uXXXX 转义，
    ConfigParser 会直接抛 MissingSectionHeaderError。这里只需要匹配一行。
    """
    fallback = '3.0'
    libDir = os.path.join(DATAX_HOME, 'lib')
    if not os.path.isdir(libDir):
        return fallback
    for name in sorted(os.listdir(libDir)):
        if not (name.startswith('datax-core-') and name.endswith('.jar')):
            continue
        try:
            with zipfile.ZipFile(os.path.join(libDir, name)) as zf:
                raw = zf.read('com/alibaba/datax/core/util/LocalStrings.properties')
        except Exception:
            continue
        if not isinstance(raw, str):
            raw = raw.decode('utf-8', 'replace')
        for line in raw.splitlines():
            line = line.strip()
            if line.startswith('datax.version='):
                value = line[len('datax.version='):].strip()
                if value and '$' not in value:
                    return value
    return fallback


DATAX_VERSION = 'DATAX-OPENSOURCE-' + resolveDataxVersion()

if isWindows():
    codecs.register(lambda name: name == 'cp65001' and codecs.lookup('utf-8') or None)
    CLASS_PATH = ("%s/lib/*") % (DATAX_HOME)
else:
    CLASS_PATH = ("%s/lib/*:.") % (DATAX_HOME)
LOGBACK_FILE = ("%s/conf/logback.xml") % (DATAX_HOME)
# 下面的启动参数都用列表表示：java 命令最终以"参数列表"的方式启动，
# 不再把整条命令拼成字符串交给 shell 二次解析。
# 拼字符串的做法会让 -p 传入的内容被 shell 再解释一遍：SQL 里的单引号会被
# 当成 shell 引号吃掉，空格会把参数拆散（见 issue #1851）。
DEFAULT_JVM = [
    "-Xms1g",
    "-Xmx1g",
    "-XX:+HeapDumpOnOutOfMemoryError",
    "-XX:HeapDumpPath=%s/log" % (DATAX_HOME),
]
# -Djava.security.egd 指向 /dev/urandom，Windows 上这个路径不存在。
# 之前一直挂着也没报错（JVM 会忽略无效的 egd 路径），但会污染启动参数，
# 这里按平台决定是否追加。
SECURITY_EGD = [] if isWindows() else ["-Djava.security.egd=file:///dev/urandom"]
DEFAULT_PROPERTY_CONF = [
    "-Dfile.encoding=UTF-8",
    "-Dlogback.statusListenerClass=ch.qos.logback.core.status.NopStatusListener",
] + SECURITY_EGD + [
    "-Ddatax.home=%s" % (DATAX_HOME),
    "-Dlogback.configurationFile=%s" % (LOGBACK_FILE),
]
REMOTE_DEBUG_CONFIG = [
    "-Xdebug",
    "-Xrunjdwp:transport=dt_socket,server=y,address=9999",
]

# 一个 JVM 参数的起始位置：位于行首或空白之后，且以 "-" 加一个字母开头。
# 这样 "-Xmx1g"、"-Dkey=value" 会被识别成新参数，而 "-1"（负数）不会。
JVM_PARAM_START_PATTERN = re.compile(r'(?:(?<=\s)|^)(-[A-Za-z])')

RET_STATE = {
    "KILL": 143,
    "FAIL": -1,
    "OK": 0,
    "RUN": 1,
    "RETRY": 2
}


def getLocalIp():
    try:
        return socket.gethostbyname(socket.getfqdn(socket.gethostname()))
    except:
        return "Unknown"


def suicide(signum, e):
    global child_process
    sys.stderr.write("[Error] DataX receive unexpected signal %d, starts to suicide.\n" % (signum))

    if child_process:
        child_process.send_signal(signal.SIGQUIT)
        time.sleep(1)
        child_process.kill()
    sys.stderr.write("DataX Process was killed ! you did ?\n")
    sys.exit(RET_STATE["KILL"])


def register_signal():
    if not isWindows():
        global child_process
        signal.signal(2, suicide)
        signal.signal(3, suicide)
        signal.signal(15, suicide)


def getOptionParser():
    usage = "usage: %prog [options] job-url-or-path"
    parser = OptionParser(usage=usage)

    prodEnvOptionGroup = OptionGroup(parser, "Product Env Options",
                                     "Normal user use these options to set jvm parameters, job runtime mode etc. "
                                     "Make sure these options can be used in Product Env.")
    prodEnvOptionGroup.add_option("-j", "--jvm", metavar="<jvm parameters>", dest="jvmParameters", action="store",
                                  default=None, help="Set jvm parameters if necessary.")
    prodEnvOptionGroup.add_option("--jobid", metavar="<job unique id>", dest="jobid", action="store", default="-1",
                                  help="Set job unique id when running by Distribute/Local Mode.")
    prodEnvOptionGroup.add_option("-m", "--mode", metavar="<job runtime mode>",
                                  action="store", default="standalone",
                                  help="Set job runtime mode such as: standalone, local, distribute. "
                                       "Default mode is standalone.")
    prodEnvOptionGroup.add_option("-p", "--params", metavar="<parameter used in job config>",
                                  action="store", dest="params",
                                  help='Set job parameter, eg: the source tableName you want to set it by command, '
                                       'then you can use like this: -p"-DtableName=your-table-name", '
                                       'if you have mutiple parameters: -p"-DtableName=your-table-name -DcolumnName=your-column-name".'
                                       'Note: you should config in you job tableName with ${tableName}.')
    prodEnvOptionGroup.add_option("-r", "--reader", metavar="<parameter used in view job config[reader] template>",
                                  action="store", dest="reader", type="string",
                                  help='View job config[reader] template, eg: mysqlreader,streamreader')
    prodEnvOptionGroup.add_option("-w", "--writer", metavar="<parameter used in view job config[writer] template>",
                                  action="store", dest="writer", type="string",
                                  help='View job config[writer] template, eg: mysqlwriter,streamwriter')
    prodEnvOptionGroup.add_option("--warmup", metavar="<plugins|all>", dest="warmup", action="store", default=None,
                                  help="Pre-download plugin dependencies without running a job (lite package). "
                                       "Use 'all' or comma-separated plugin names, eg: mysqlreader,mysqlwriter.")
    parser.add_option_group(prodEnvOptionGroup)

    devEnvOptionGroup = OptionGroup(parser, "Develop/Debug Options",
                                    "Developer use these options to trace more details of DataX.")
    devEnvOptionGroup.add_option("-d", "--debug", dest="remoteDebug", action="store_true",
                                 help="Set to remote debug mode.")
    devEnvOptionGroup.add_option("--loglevel", metavar="<log level>", dest="loglevel", action="store",
                                 default="info", help="Set log level such as: debug, info, all etc.")
    parser.add_option_group(devEnvOptionGroup)

    # 单独一组：只打印版本号就退出，不看 job 参数
    versionOptionGroup = OptionGroup(parser, "Version Options")
    versionOptionGroup.add_option("-V", "--version", dest="version", action="store_true",
                                  default=False,
                                  help="Print the DataX version and exit, e.g. DATAX-OPENSOURCE-3.0.1")
    parser.add_option_group(versionOptionGroup)
    return parser


def generateJobConfigTemplate(reader, writer):
    readerRef = "Please refer to the %s document:\n     https://github.com/alibaba/DataX/blob/master/%s/doc/%s.md \n" % (
        reader, reader, reader)
    writerRef = "Please refer to the %s document:\n     https://github.com/alibaba/DataX/blob/master/%s/doc/%s.md \n " % (
        writer, writer, writer)
    print(readerRef)
    print(writerRef)
    jobGuid = 'Please save the following configuration as a json file and  use\n     python {DATAX_HOME}/bin/datax.py {JSON_FILE_NAME}.json \nto run the job.\n'
    print(jobGuid)
    jobTemplate = {
        "job": {
            "setting": {
                "speed": {
                    "channel": ""
                }
            },
            "content": [
                {
                    "reader": {},
                    "writer": {}
                }
            ]
        }
    }
    readerTemplatePath = "%s/plugin/reader/%s/plugin_job_template.json" % (DATAX_HOME, reader)
    writerTemplatePath = "%s/plugin/writer/%s/plugin_job_template.json" % (DATAX_HOME, writer)
    try:
        readerPar = readPluginTemplate(readerTemplatePath)
    except:
        print("Read reader[%s] template error: can\'t find file %s" % (reader, readerTemplatePath))
    try:
        writerPar = readPluginTemplate(writerTemplatePath)
    except:
        print("Read writer[%s] template error: : can\'t find file %s" % (writer, writerTemplatePath))
    jobTemplate['job']['content'][0]['reader'] = readerPar
    jobTemplate['job']['content'][0]['writer'] = writerPar
    print(json.dumps(jobTemplate, indent=4, sort_keys=True))


def readPluginTemplate(plugin):
    with open(plugin, 'r') as f:
        return json.load(f)


def readJobConfig(jobResource):
    """读 job 配置（本地文件或 URL），仅供轻量版依赖补齐用。

    读不到/解析不了就返回 None：真正的报错留给 Engine，这里不掩盖。
    """
    try:
        if isUrl(jobResource):
            if sys.version_info.major >= 3:
                from urllib.request import urlopen
            else:
                from urllib2 import urlopen
            raw = urlopen(jobResource, timeout=30).read()
            if isinstance(raw, bytes):
                raw = raw.decode('utf-8')
            return json.loads(raw)
        path = jobResource
        if path.lower().startswith('file://'):
            path = path[len('file://'):]
        with open(path, 'r') as f:
            return json.load(f)
    except Exception:
        return None


def lockPluginDeps(f):
    """插件级下载锁：同一机器多个 job 并发时，只让一个进程拉依赖。"""
    if isWindows():
        import msvcrt
        f.seek(0)
        while True:
            try:
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
                return
            except OSError:
                time.sleep(1)
    else:
        import fcntl
        fcntl.flock(f.fileno(), fcntl.LOCK_EX)


def unlockPluginDeps(f):
    if isWindows():
        import msvcrt
        try:
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
        except Exception:
            pass
    else:
        import fcntl
        fcntl.flock(f.fileno(), fcntl.LOCK_UN)


def ensureDeps(baseDir, label):
    """按目录粒度补齐 Maven 三方依赖（轻量版 release）。

    目录下有构建期生成的 deps-pom.xml（钉死 GAV，见 scripts/build-lite.py）
    才需要下载；全量包与零三方依赖的插件（如 streamreader）没有该文件，直接跳过。
    引擎 lib/ 与每个插件目录都走这一套：锁、标记、mvnw 调用完全一致。
    .deps-ok 标记存 deps-pom.xml 的 sha256：清单变了（换版本/升级）会自动重拉。
    下载只增不删：用户手动放进目录的 jar 不受影响。

    返回 True 表示就绪/无需下载，False 表示下载失败（由调用方决定是否退出）。
    """
    depsPom = os.path.join(baseDir, 'deps-pom.xml')
    if not os.path.isfile(depsPom):
        return True
    with open(depsPom, 'rb') as f:
        expected = hashlib.sha256(f.read()).hexdigest()
    marker = os.path.join(baseDir, '.deps-ok')

    def markerReady():
        try:
            with open(marker, 'r') as f:
                return f.read().strip() == expected
        except Exception:
            return False

    if markerReady():
        return True
    lockFile = open(os.path.join(baseDir, '.deps.lock'), 'a+')
    try:
        lockPluginDeps(lockFile)
        if markerReady():  # 并发 job 可能已经拉好
            return True
        print('[DataX] %s 首次运行（或依赖清单已更新），正在通过 mvnw 下载依赖...' % label)
        sys.stdout.flush()
        # wrapper 随 lite 包收敛在 bin/.mvn/ 下（mvnw 副本按脚本自身目录找
        # wrapper/maven-wrapper.properties，与 cwd 无关）；全量包不带 wrapper，
        # 该文件不存在时直接报错
        mvnw = os.path.join(DATAX_HOME, 'bin', '.mvn', 'mvnw.cmd' if isWindows() else 'mvnw')
        if not os.path.isfile(mvnw):
            sys.stderr.write('[Error] 轻量版缺少 Maven Wrapper：%s\n' % mvnw)
            return False
        cmd = [mvnw, '-B', '-f', depsPom, 'generate-resources']
        if isWindows():
            cmd = ['cmd', '/c'] + cmd
        try:
            subprocess.check_call(cmd, cwd=DATAX_HOME)
        except subprocess.CalledProcessError as e:
            sys.stderr.write('[Error] %s 依赖下载失败（exit %d）。请检查网络与 Maven 镜像；'
                             '离线环境请改用完整版 release。\n' % (label, e.returncode))
            return False
        tmp = marker + '.tmp.%d' % os.getpid()
        with open(tmp, 'w') as f:
            f.write(expected + '\n')
        if hasattr(os, 'replace'):
            os.replace(tmp, marker)
        else:
            if os.path.exists(marker):
                os.remove(marker)
            os.rename(tmp, marker)
        print('[DataX] %s 依赖就绪。' % label)
        sys.stdout.flush()
        return True
    finally:
        unlockPluginDeps(lockFile)
        lockFile.close()


def ensureEngineDeps():
    """启动 JVM 前补齐引擎 lib/ 的三方依赖（轻量版）。

    必须在任何作业（含 stream 自检）之前完成：java -classpath lib/* 在
    JVM 启动时展开，缺 slf4j/logback 等直接在 Engine.<clinit> 报
    NoClassDefFoundError，轮不到插件级下载。全量包无 lib/deps-pom.xml，
    ensureDeps 直接返回 True，行为不变。
    """
    return ensureDeps(os.path.join(DATAX_HOME, 'lib'), '引擎 lib')


def ensureOnePluginDeps(ptype, name):
    """按插件粒度补齐 Maven 三方依赖（详见 ensureDeps）。"""
    pluginDir = os.path.join(DATAX_HOME, 'plugin', ptype, name)
    return ensureDeps(pluginDir, '插件 %s/%s' % (ptype, name))


def ensurePluginDependencies(jobResource):
    """启动 JVM 前，按 job 里用到的 reader/writer 逐个补齐依赖（插件粒度）。"""
    config = readJobConfig(jobResource)
    if not config:
        return
    seen = set()
    for content in (config.get('job', {}).get('content') or []):
        for ptype in ('reader', 'writer'):
            name = (content.get(ptype) or {}).get('name')
            if name and (ptype, name) not in seen:
                seen.add((ptype, name))
                if not ensureOnePluginDeps(ptype, name):
                    sys.exit(RET_STATE['FAIL'])


def warmupPlugins(spec):
    """--warmup：预先下载依赖（引擎 lib + 插件），不必跑作业（轻量版 release）。

    spec 为 'all'（所有带 deps-pom.xml 的插件）或逗号分隔的插件名
    （如 mysqlreader,mysqlwriter；按名字在 reader/writer 下定位）。
    引擎 lib 总是先补（任何作业都需要它）；插件逐个下载，失败不中断，
    最后汇总；全部成功返回 True。
    """
    if not ensureEngineDeps():
        return False
    targets = []
    if spec.strip().lower() == 'all':
        for ptype in ('reader', 'writer'):
            base = os.path.join(DATAX_HOME, 'plugin', ptype)
            if not os.path.isdir(base):
                continue
            for name in sorted(os.listdir(base)):
                if os.path.isfile(os.path.join(base, name, 'deps-pom.xml')):
                    targets.append((ptype, name))
    else:
        for raw in spec.split(','):
            name = raw.strip()
            if not name:
                continue
            found = False
            for ptype in ('reader', 'writer'):
                if os.path.isdir(os.path.join(DATAX_HOME, 'plugin', ptype, name)):
                    targets.append((ptype, name))
                    found = True
            if not found:
                sys.stderr.write('[Warn] 找不到插件：%s\n' % name)
    if not targets:
        print('[DataX] 没有需要下载依赖的插件。')
        return True
    ok = skipped = 0
    failed = []
    for ptype, name in targets:
        if not os.path.isfile(os.path.join(DATAX_HOME, 'plugin', ptype, name, 'deps-pom.xml')):
            print('[DataX] 插件 %s/%s 无第三方依赖，跳过。' % (ptype, name))
            skipped += 1
            continue
        if ensureOnePluginDeps(ptype, name):
            ok += 1
        else:
            failed.append('%s/%s' % (ptype, name))
    print('[DataX] warmup 完成：成功 %d，跳过 %d，失败 %d。' % (ok, skipped, len(failed)))
    if failed:
        sys.stderr.write('[Error] 以下插件依赖下载失败：%s\n' % ', '.join(failed))
        return False
    return True


def isUrl(path):
    if not path:
        return False

    assert (isinstance(path, str))
    m = re.match(r"^http[s]?://\S+\w*", path.lower())
    if m:
        return True
    else:
        return False


def splitJvmParams(params):
    """把 -p 传入的参数串切分成一个个 JVM 参数。

    -D<key>=<value> 的 value 一直保留到下一个 JVM 参数之前，因此 value 里的
    空格、单引号等字符都会原样传给 JVM，不会再被 shell 当成引号或分隔符。
    """
    text = params.strip()
    if not text:
        return []

    starts = [m.start() for m in JVM_PARAM_START_PATTERN.finditer(text)]
    if not starts:
        return [text]

    result = []
    if starts[0] > 0:
        result.append(text[:starts[0]].strip())
    for index, start in enumerate(starts):
        end = starts[index + 1] if index + 1 < len(starts) else len(text)
        result.append(text[start:end].strip())
    return result


def buildJavaCommand(options, args):
    """构造 java 的启动参数列表。

    返回列表而不是拼好的字符串：整条命令交给 shell 解析时，-p 传入的内容会被
    shell 再解释一遍，SQL 里的单引号会被吃掉、空格会把参数拆散（issue #1851）。
    """
    jvmCommand = list(DEFAULT_JVM)
    if options.jvmParameters:
        jvmCommand += options.jvmParameters.split()

    if options.remoteDebug:
        jvmCommand += REMOTE_DEBUG_CONFIG
        print('local ip: ', getLocalIp())

    if options.loglevel:
        jvmCommand.append("-Dloglevel=%s" % (options.loglevel))

    # jobResource 可能是 URL，也可能是本地文件路径（相对,绝对）
    jobResource = args[0]
    if not isUrl(jobResource):
        jobResource = os.path.abspath(jobResource)
        if jobResource.lower().startswith("file://"):
            jobResource = jobResource[len("file://"):]

    # Windows 下 os.path.abspath 返回的是反斜杠路径，只替换 '/' 会让
    # 日志文件名变成 '\job\a_json' 这种带反斜杠的形式。
    jobParams = ["-Dlog.file.name=%s" % (jobResource[-20:].replace('\\', '_').replace('/', '_').replace('.', '_'))]
    if options.params:
        jobParams += splitJvmParams(options.params)

    command = ["java", "-server"]
    command += jvmCommand
    command += DEFAULT_PROPERTY_CONF
    command += ["-classpath", CLASS_PATH]
    command += jobParams
    command += [
        "com.alibaba.datax.core.Engine",
        "-mode", options.mode or "standalone",
        "-jobid", options.jobid or "-1",
        "-job", jobResource,
    ]
    return command


def printCopyright():
    print('''
DataX (%s), From Alibaba !
Copyright (C) 2010-2027, Alibaba Group. All Rights Reserved.

''' % DATAX_VERSION)
    sys.stdout.flush()


if __name__ == "__main__":
    # --version 只输出裸版本号，方便脚本 `datax.py --version` 直接取用，
    # 因此这个模式下不打印版权横幅；其余场景保持原样。
    if not any(arg in ("-V", "--version") for arg in sys.argv[1:]):
        printCopyright()
    parser = getOptionParser()
    options, args = parser.parse_args(sys.argv[1:])
    if options.version:
        # 只输出版本号本身，便于脚本解析
        print(DATAX_VERSION)
        sys.exit(RET_STATE['OK'])
    if options.reader is not None and options.writer is not None:
        generateJobConfigTemplate(options.reader, options.writer)
        sys.exit(RET_STATE['OK'])
    if options.warmup:
        success = warmupPlugins(options.warmup)
        sys.exit(RET_STATE['OK'] if success else RET_STATE['FAIL'])
    if len(args) != 1:
        parser.print_help()
        sys.exit(RET_STATE['FAIL'])

    # 轻量版 release：启动 JVM 前先补齐引擎 lib（含 stream 自检也要），
    # 再按插件粒度补齐插件依赖（全量包无 deps-pom.xml，无感跳过）
    if not ensureEngineDeps():
        sys.exit(RET_STATE['FAIL'])
    ensurePluginDependencies(args[0])

    startCommand = buildJavaCommand(options, args)
    # print startCommand

    # 不再经过 shell：-p 传入的内容（含 SQL 里的空格、单引号）原样交给 JVM。
    child_process = subprocess.Popen(startCommand)
    register_signal()
    (stdout, stderr) = child_process.communicate()

    sys.exit(child_process.returncode)
