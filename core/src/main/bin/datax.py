#!/usr/bin/env python
# -*- coding:utf-8 -*-
"""DataX 启动入口（Python 版，需本机 Python 2/3）。

只做 JVM 启动前的事：定位 DATAX_HOME、找 java、拼启动期参数、机械提取 -j/-d；
其余逻辑在 com.alibaba.datax.core.boot.Bootstrap，三个入口共用同一份实现。
"""

import os
import subprocess
import sys

HOME = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
WINDOWS = os.name == 'nt'
BOOT = 'com.alibaba.datax.core.boot.Bootstrap'
DEBUG_FLAGS = ['-Xdebug', '-Xrunjdwp:transport=dt_socket,server=y,address=9999']


def javaCommand():
    home = os.environ.get('JAVA_HOME')
    if home:
        candidate = os.path.join(home, 'bin', 'java.exe' if WINDOWS else 'java')
        if os.path.isfile(candidate):
            return candidate
    return 'java'


def coreJar():
    lib = os.path.join(HOME, 'lib')
    if os.path.isdir(lib):
        for name in sorted(os.listdir(lib)):
            if name.startswith('datax-core-') and name.endswith('.jar'):
                return os.path.join(lib, name)
    return None


def jvmExtras(argv):
    """机械提取 -j/--jvm 的值与 -d，不做语义判断（合法性由 Java 裁决）。"""
    extra = []
    debug = []
    expect = None
    for arg in argv:
        if expect:
            if expect == 'jvm':
                extra.extend(arg.split())
            expect = None
            continue
        if arg == '--':
            break
        if arg.startswith('--'):
            if arg.startswith('--jvm='):
                extra.extend(arg[len('--jvm='):].split())
            elif '=' in arg:
                pass                      # 内联值，不吃下一个 token
            elif arg == '--jvm':
                expect = 'jvm'
            elif arg == '--debug':
                debug = DEBUG_FLAGS
            elif arg not in ('--help', '--version'):
                expect = 'other'          # 其余长选项都取值：新增选项不必改脚本
            continue
        if arg.startswith('-') and len(arg) > 1:
            rest = arg[1:]
            while rest:
                char, rest = rest[0], rest[1:]
                if char == 'd':
                    debug = DEBUG_FLAGS
                elif char == 'j':
                    if rest:
                        extra.extend(rest.split())
                    else:
                        expect = 'jvm'
                    break
                elif char in 'pmrw':
                    if not rest:
                        expect = 'other'
                    break
                elif char not in 'Vh':
                    break         # 未知短字母：停止扫描，-Dx=d 这类值不是选项
    return extra, debug


def main():
    java = javaCommand()
    jar = coreJar()
    if jar is None:
        sys.stderr.write('[DataX] 错误：缺少引擎 jar：%s\n' % os.path.join(HOME, 'lib', 'datax-core-*.jar'))
        return 255
    args = sys.argv[1:]
    extra, debug = jvmExtras(args)

    # 引擎 lib 必须在 JVM 启动前补齐：classpath 启动时定死
    prepare = [java, '-Dfile.encoding=UTF-8', '-Ddatax.home=%s' % HOME,
               '-classpath', jar, BOOT, '--prepare-engine'] + args
    try:
        code = subprocess.call(prepare)
    except KeyboardInterrupt:
        return 130
    except OSError as e:
        sys.stderr.write('[DataX] 错误：找不到 java（%s）。请设置 JAVA_HOME 或把 java 加入 PATH。\n' % e)
        return 255
    if code != 0:
        return code

    properties = ['-Dfile.encoding=UTF-8',
                  '-Dlogback.statusListenerClass=ch.qos.logback.core.status.NopStatusListener',
                  '-Ddatax.home=%s' % HOME,
                  '-Dlogback.configurationFile=%s' % os.path.join(HOME, 'conf', 'logback.xml')]
    if not WINDOWS:
        properties.append('-Djava.security.egd=file:///dev/urandom')
    classpath = os.path.join(HOME, 'lib', '*') + ('' if WINDOWS else ':.')
    # 默认堆参数在前、用户 -j 在后（JVM 取最后一个）；args 原样透传，-p 的空格引号不丢
    command = [java, '-server', '-Xms1g', '-Xmx1g', '-XX:+HeapDumpOnOutOfMemoryError',
               '-XX:HeapDumpPath=%s' % os.path.join(HOME, 'log')] + extra + debug + properties
    command += ['-classpath', classpath, BOOT] + args
    if WINDOWS:
        try:
            return subprocess.call(command)
        except KeyboardInterrupt:
            return 130
    os.execvp(java, command)


if __name__ == '__main__':
    sys.exit(main())