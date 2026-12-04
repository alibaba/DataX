#!/usr/bin/env python
# -*- coding:utf-8 -*-

import codecs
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
from string import Template

# 保留：历史脚本/用户自建封装可能引用了这个名字。当前实现已不再依赖分支。
ispy2 = sys.version_info.major == 2

def isWindows():
    return platform.system() == 'Windows'


def quoteShellArg(value):
    """把值拼进 shell 命令串之前先加一层引用。

    最终命令是交给 shell 解析的（subprocess.Popen(..., shell=True)），
    路径里只要有空格（Windows 上默认的 "C:\\Program Files\\..."），
    不加引用就会被 shell 拆成两个参数，后一段还会被当成主类名，
    报「找不到或无法加载主类 Files\\datax.log」。
    """
    if isWindows():
        # cmd.exe 只认双引号；Windows 路径本身不允许出现双引号
        return '"%s"' % value
    # POSIX shell：用单引号包起来，内部的单引号用 '"'"' 断开再接上。
    # 规则与 Python 3.3+ 的 shlex.quote 一致，但没有直接用它：
    # shlex.quote 在 Python 2.7 里不存在（2.7 只有 shlex.split，
    # 等价物在 pipes.quote），而 bin/datax.py 要在 Python 2 和 3 下
    # 行为一致，所以这里自己实现，不引入版本相关的 import。
    return "'" + value.replace("'", "'\"'\"'") + "'"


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
    CLASS_PATH = quoteShellArg("%s/lib/*" % (DATAX_HOME))
else:
    CLASS_PATH = quoteShellArg("%s/lib/*:." % (DATAX_HOME))
LOGBACK_FILE = quoteShellArg("%s/conf/logback.xml" % (DATAX_HOME))
DEFAULT_JVM = "-Xms1g -Xmx1g -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=%s" % (
    quoteShellArg("%s/log" % (DATAX_HOME)))
# -Djava.security.egd 指向 /dev/urandom，Windows 上这个路径不存在。
# 之前一直挂着也没报错（JVM 会忽略无效的 egd 路径），但会污染启动参数，
# 这里按平台决定是否追加。
SECURITY_EGD = "" if isWindows() else " -Djava.security.egd=file:///dev/urandom"
DEFAULT_PROPERTY_CONF = "-Dfile.encoding=UTF-8 -Dlogback.statusListenerClass=ch.qos.logback.core.status.NopStatusListener%s -Ddatax.home=%s -Dlogback.configurationFile=%s" % (
    SECURITY_EGD, quoteShellArg(DATAX_HOME), LOGBACK_FILE)
ENGINE_COMMAND = "java -server ${jvm} %s -classpath %s  ${params} com.alibaba.datax.core.Engine -mode ${mode} -jobid ${jobid} -job ${job}" % (
    DEFAULT_PROPERTY_CONF, CLASS_PATH)
REMOTE_DEBUG_CONFIG = "-Xdebug -Xrunjdwp:transport=dt_socket,server=y,address=9999"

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
                                  default=DEFAULT_JVM, help="Set jvm parameters if necessary.")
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
    parser.add_option_group(prodEnvOptionGroup)

    devEnvOptionGroup = OptionGroup(parser, "Develop/Debug Options",
                                    "Developer use these options to trace more details of DataX.")
    devEnvOptionGroup.add_option("-d", "--debug", dest="remoteDebug", action="store_true",
                                 help="Set to remote debug mode.")
    devEnvOptionGroup.add_option("--loglevel", metavar="<log level>", dest="loglevel", action="store",
                                 default="info", help="Set log level such as: debug, info, all etc.")
    parser.add_option_group(devEnvOptionGroup)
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


def isUrl(path):
    if not path:
        return False

    assert (isinstance(path, str))
    m = re.match(r"^http[s]?://\S+\w*", path.lower())
    if m:
        return True
    else:
        return False


def buildStartCommand(options, args):
    commandMap = {}
    tempJVMCommand = DEFAULT_JVM
    if options.jvmParameters:
        tempJVMCommand = tempJVMCommand + " " + options.jvmParameters

    if options.remoteDebug:
        tempJVMCommand = tempJVMCommand + " " + REMOTE_DEBUG_CONFIG
        print('local ip: ', getLocalIp())

    if options.loglevel:
        tempJVMCommand = tempJVMCommand + " " + ("-Dloglevel=%s" % (options.loglevel))

    if options.mode:
        commandMap["mode"] = options.mode

    # jobResource 可能是 URL，也可能是本地文件路径（相对,绝对）
    jobResource = args[0]
    if not isUrl(jobResource):
        jobResource = os.path.abspath(jobResource)
        if jobResource.lower().startswith("file://"):
            jobResource = jobResource[len("file://"):]

    # Windows 下 os.path.abspath 返回的是反斜杠路径，只替换 '/' 会让
    # 日志文件名变成 '\job\a_json' 这种带反斜杠的形式。
    logFileName = jobResource[-20:].replace('\\', '_').replace('/', '_').replace('.', '_')
    # 文件名里可能还带空格，同样要引用，否则会被 shell 拆成两个参数
    jobParams = ("-Dlog.file.name=%s") % (quoteShellArg(logFileName))
    if options.params:
        jobParams = jobParams + " " + options.params

    if options.jobid:
        commandMap["jobid"] = options.jobid

    commandMap["jvm"] = tempJVMCommand
    commandMap["params"] = jobParams
    # job 可能是 URL，URL 不能加引号；本地路径要引用，否则路径里的空格会被拆开
    commandMap["job"] = jobResource if isUrl(jobResource) else quoteShellArg(jobResource)

    return Template(ENGINE_COMMAND).substitute(**commandMap)


def printCopyright():
    print('''
DataX (%s), From Alibaba !
Copyright (C) 2010-2017, Alibaba Group. All Rights Reserved.

''' % DATAX_VERSION)
    sys.stdout.flush()


if __name__ == "__main__":
    printCopyright()
    parser = getOptionParser()
    options, args = parser.parse_args(sys.argv[1:])
    if options.reader is not None and options.writer is not None:
        generateJobConfigTemplate(options.reader, options.writer)
        sys.exit(RET_STATE['OK'])
    if len(args) != 1:
        parser.print_help()
        sys.exit(RET_STATE['FAIL'])

    startCommand = buildStartCommand(options, args)
    # print startCommand

    child_process = subprocess.Popen(startCommand, shell=True)
    register_signal()
    (stdout, stderr) = child_process.communicate()

    sys.exit(child_process.returncode)
