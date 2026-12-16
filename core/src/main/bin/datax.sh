#!/usr/bin/env bash
# DataX 启动脚本（bash）：参数与 bin/datax.py 完全一致，不需要 Python。
#
# 分工：本脚本只做「JVM 启动前必须知道的事」——
#   1. 定位 DATAX_HOME（脚本自身路径的上一级）
#   2. 找 java（JAVA_HOME 优先，其次 PATH）
#   3. 引导 classpath：只放 datax-core jar。多了会让 parent-first 把 core 类交回
#      app loader，轻量包运行时下载的三方 jar 就看不见（Engine 会 NoClassDefFoundError）
#   4. 静态 JVM 参数（堆、HeapDump、UTF-8、logback、datax.home…）
#   5. 机械提取 -j/--jvm 的值与 -d/--debug（这两类是启动期参数，进程内改不了）
#   6. 原样把参数递给 Java，退出码由 Java/Engine 决定
# 其余逻辑（解析校验、版本横幅、-r/-w 模板、依赖补齐、--warmup、拉起 Engine）
# 全在 com.alibaba.datax.core.boot.Bootstrap，与 datax.py 行为对齐。
#
# 注意：脚本对 -j/-d 只取值、不做语义判断；合法性由 Java 侧裁决。
# 因此这里刻意不支持长选项缩写（--jv），Java 侧同样不支持，避免两边不一致。

set -eu

# ---- 1. DATAX_HOME（解析软链，支持相对路径与含空格路径）----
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

# ---- 2. java ----
if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/java" ]; then
    JAVACMD="$JAVA_HOME/bin/java"
else
    JAVACMD="$(command -v java || true)"
fi
if [ -z "${JAVACMD:-}" ]; then
    echo "[Error] 找不到 java：请设置 JAVA_HOME 或把 java 加入 PATH（DataX 需要 JDK/JRE 8 及以上）。" >&2
    exit 255
fi

# ---- 3. 引导 classpath：只 core jar ----
CORE_JAR=""
for candidate in "$DATAX_HOME"/lib/datax-core-*.jar; do
    if [ -f "$candidate" ]; then
        CORE_JAR="$candidate"
        break
    fi
done
if [ -z "$CORE_JAR" ]; then
    echo "[Error] 缺少引擎 jar：$DATAX_HOME/lib/datax-core-*.jar（发行包不完整？）" >&2
    exit 255
fi

# ---- 5. 机械提取 -j / -d ----
JVM_EXTRA=""
DEBUG_OPTS=""
DEBUG_FLAGS="-Xdebug -Xrunjdwp:transport=dt_socket,server=y,address=9999"
# expect：上一个 token 是取值选项且值在下一个 token 时为 jvm/other，
# 下一个 token 就只当值看，不再当选项扫（否则 -j "-Xdebug" 会被误认为 -d）。
expect=""
for arg in "$@"; do
    if [ -n "$expect" ]; then
        if [ "$expect" = "jvm" ]; then
            JVM_EXTRA="$arg"
        fi
        expect=""
        continue
    fi
    case "$arg" in
        --) break ;;
        --jvm=*) JVM_EXTRA="${arg#--jvm=}" ;;
        --jvm) expect="jvm" ;;
        --debug) DEBUG_OPTS="$DEBUG_FLAGS" ;;
        --warmup|--loglevel|--jobid) expect="other" ;;
        --*) ;;
        -*)
            # 短选项（含合写 -dV / 粘连 -j-Xmx2g）：逐字符扫到第一个取值选项为止
            rest="${arg#-}"
            while [ -n "$rest" ]; do
                c="${rest%"${rest#?}"}"
                rest="${rest#?}"
                case "$c" in
                    d) DEBUG_OPTS="$DEBUG_FLAGS" ;;
                    j)
                        if [ -n "$rest" ]; then JVM_EXTRA="$rest"; else expect="jvm"; fi
                        break
                        ;;
                    p|m|r|w)
                        if [ -z "$rest" ]; then expect="other"; fi
                        break
                        ;;
                    *) ;;
                esac
            done
            ;;
    esac
done

# ---- 4/6. 启动期参数 + 原样递参 ----
# 默认堆参数在前、用户 -j 在后：JVM 取最后一个 -Xmx/-Xms，与 datax.py 的顺序一致。
# JVM_EXTRA/DEBUG_OPTS 故意不加引号：它们要按空白拆成多个 JVM 参数。
# "$@" 加引号：-p 里的空格与单引号原样传给 Java（issue #1851）。
EGD_OPTS="-Djava.security.egd=file:///dev/urandom"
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
    $EGD_OPTS \
    "-Ddatax.home=$DATAX_HOME" \
    "-Dlogback.configurationFile=$DATAX_HOME/conf/logback.xml" \
    -classpath "$CORE_JAR" \
    com.alibaba.datax.core.boot.Bootstrap \
    "$@"