#!/usr/bin/env bash
# DataX 启动脚本（bash）。
#
# 只做 JVM 启动前的事：定位 DATAX_HOME、找 java、拼启动期参数、机械提取 -j/-d；
# 其余逻辑在 com.alibaba.datax.core.boot.Bootstrap。
# 先跑一次 --prepare-engine 补齐引擎 lib（classpath 启动时定死），再用 lib/* 起正式 JVM。

set -eu

SOURCE="$0"
while [ -h "$SOURCE" ]; do
    DIR="$(cd -P "$(dirname "$SOURCE")" && pwd)"
    SOURCE="$(readlink "$SOURCE")"
    case "$SOURCE" in
        /*) ;;
        *) SOURCE="$DIR/$SOURCE" ;;
    esac
done
DATAX_HOME="$(cd -P "$(dirname "$SOURCE")/.." && pwd)"

if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/java" ]; then
    JAVACMD="$JAVA_HOME/bin/java"
else
    JAVACMD="$(command -v java || true)"
fi
if [ -z "${JAVACMD:-}" ]; then
    echo "[DataX] 错误：找不到 java，请设置 JAVA_HOME 或把 java 加入 PATH。" >&2
    exit 255
fi

CORE_JAR=""
for candidate in "$DATAX_HOME"/lib/datax-core-*.jar; do
    if [ -f "$candidate" ]; then
        CORE_JAR="$candidate"
        break
    fi
done
if [ -z "$CORE_JAR" ]; then
    echo "[DataX] 错误：缺少引擎 jar：$DATAX_HOME/lib/datax-core-*.jar" >&2
    exit 255
fi

JVM_EXTRA=""
DEBUG_OPTS=""
DEBUG_FLAGS="-Xdebug -Xrunjdwp:transport=dt_socket,server=y,address=9999"
# expect：取值选项的值在下一个 token 时，下一个 token 只当值看（否则 -j "-Xdebug" 会被当成 -d）
expect=""
for arg in "$@"; do
    if [ -n "$expect" ]; then
        if [ "$expect" = "jvm" ]; then
            JVM_EXTRA="$JVM_EXTRA $arg"
        fi
        expect=""
        continue
    fi
    case "$arg" in
        --) break ;;
        --jvm=*) JVM_EXTRA="$JVM_EXTRA ${arg#--jvm=}" ;;
        --*=*) ;;                       # 内联值，不吃下一个 token
        --jvm) expect="jvm" ;;
        --debug) DEBUG_OPTS="$DEBUG_FLAGS" ;;
        --help|--version) ;;
        --*) expect="other" ;;          # 其余长选项都取值：新增选项不必改脚本
        -*)
            rest="${arg#-}"
            while [ -n "$rest" ]; do
                c="${rest%"${rest#?}"}"
                rest="${rest#?}"
                case "$c" in
                    d) DEBUG_OPTS="$DEBUG_FLAGS" ;;
                    j)
                        if [ -n "$rest" ]; then JVM_EXTRA="$JVM_EXTRA $rest"; else expect="jvm"; fi
                        break
                        ;;
                    p|m|r|w)
                        if [ -z "$rest" ]; then expect="other"; fi
                        break
                        ;;
                    V|h) ;;
                    *) break ;;   # 未知短字母：停止扫描，-Dx=d 这类值不是选项
                esac
            done
            ;;
    esac
done

"$JAVACMD" -Dfile.encoding=UTF-8 "-Ddatax.home=$DATAX_HOME" \
    -classpath "$CORE_JAR" com.alibaba.datax.core.boot.Bootstrap --prepare-engine "$@"

# JVM_EXTRA/DEBUG_OPTS 不加引号：要按空白拆成多个 JVM 参数。"$@" 加引号：-p 的空格引号原样传。
set -f   # 关掉 pathname expansion：-j 值里的裸 * 不该被展开成文件名
# shellcheck disable=SC2086
exec "$JAVACMD" \
    -server \
    -Xms1g -Xmx1g \
    -XX:+HeapDumpOnOutOfMemoryError \
    "-XX:HeapDumpPath=$DATAX_HOME/log" \
    $JVM_EXTRA \
    $DEBUG_OPTS \
    -Dfile.encoding=UTF-8 \
    -Dlogback.statusListenerClass=ch.qos.logback.core.status.NopStatusListener \
    -Djava.security.egd=file:///dev/urandom \
    "-Ddatax.home=$DATAX_HOME" \
    "-Dlogback.configurationFile=$DATAX_HOME/conf/logback.xml" \
    -classpath "$DATAX_HOME/lib/*:." \
    com.alibaba.datax.core.boot.Bootstrap \
    "$@"