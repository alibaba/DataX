@echo off
rem DataX 启动脚本（Windows cmd）：参数与 bin/datax.sh、bin\datax.py 完全一致，不需要 Python。
rem
rem 分工与 datax.sh 相同：只做 JVM 启动前必须知道的事——
rem   定位 DATAX_HOME、找 java、引导 classpath（只 datax-core jar）、静态 JVM 参数、
rem   机械提取 -j/--jvm 与 -d/--debug、原样递参；其余逻辑在
rem   com.alibaba.datax.core.boot.Bootstrap。
rem
rem 三个 cmd 细节（改这个文件前先读）：
rem   1. 不开 EnableDelayedExpansion：开了会把参数里的 '!' 吃掉。解析用 goto 循环，
rem      每行执行时才展开 %VAR%，所以不需要延迟展开。
rem   2. shift 不影响 %*，解析完仍能把原始参数整体递给 java。
rem   3. if 条件后面跟多条命令必须用括号块，写成 "if X==Y a & b" 时 b 会无条件执行。

setlocal
set "DATAX_HOME=%~dp0.."
for %%i in ("%DATAX_HOME%") do set "DATAX_HOME=%%~fi"

set "JAVACMD=java"
if defined JAVA_HOME if exist "%JAVA_HOME%\bin\java.exe" set "JAVACMD=%JAVA_HOME%\bin\java.exe"

set "CORE_JAR="
for %%f in ("%DATAX_HOME%\lib\datax-core-*.jar") do if not defined CORE_JAR set "CORE_JAR=%%~ff"
if not defined CORE_JAR (
    echo [Error] 缺少引擎 jar：%DATAX_HOME%\lib\datax-core-*.jar（发行包不完整？） 1>&2
    exit /b 255
)

set "JVM_EXTRA="
set "DEBUG_OPTS="
set "DEBUG_FLAGS=-Xdebug -Xrunjdwp:transport=dt_socket,server=y,address=9999"
set "EXPECT="

:parse
if "%~1"=="" goto run
set "ARG=%~1"
if defined EXPECT goto consume
rem 先按前缀分流：ARG 里可能带内部引号（如 -p"-Dk=v"），整串比较容易被引号打断
if "%ARG:~0,2%"=="--" goto longopt
if "%ARG:~0,1%"=="-" goto short
shift
goto parse

:consume
if "%EXPECT%"=="jvm" set "JVM_EXTRA=%ARG%"
set "EXPECT="
shift
goto parse

:longopt
if "%ARG%"=="--" goto run
if "%ARG%"=="--jvm" (
    set "EXPECT=jvm"
    shift
    goto parse
)
if "%ARG%"=="--debug" (
    set "DEBUG_OPTS=%DEBUG_FLAGS%"
    shift
    goto parse
)
if "%ARG%"=="--warmup" (
    set "EXPECT=other"
    shift
    goto parse
)
if "%ARG%"=="--loglevel" (
    set "EXPECT=other"
    shift
    goto parse
)
if "%ARG%"=="--jobid" (
    set "EXPECT=other"
    shift
    goto parse
)
if "%ARG:~0,7%"=="--jvm=" (
    set "JVM_EXTRA=%ARG:~7%"
    shift
    goto parse
)
shift
goto parse

:short
rem 短选项：逐字符扫（含合写 -dV、粘连 -j-Xmx2g），遇到取值选项就停
set "REST=%ARG:~1%"
:shortloop
if not defined REST goto shortdone
set "C=%REST:~0,1%"
set "REST=%REST:~1%"
if "%C%"=="d" (
    set "DEBUG_OPTS=%DEBUG_FLAGS%"
    goto shortloop
)
if "%C%"=="j" goto shortjvm
if "%C%"=="p" goto shortother
if "%C%"=="m" goto shortother
if "%C%"=="r" goto shortother
if "%C%"=="w" goto shortother
goto shortloop

:shortjvm
if defined REST (
    set "JVM_EXTRA=%REST%"
    goto shortdone
)
set "EXPECT=jvm"
goto shortdone

:shortother
if not defined REST set "EXPECT=other"
goto shortdone

:shortdone
shift
goto parse

:run
rem 默认堆参数在前、用户 -j 在后（JVM 取最后一个），与 datax.py 顺序一致。
rem JVM_EXTRA/DEBUG_OPTS 不加引号：要按空白拆成多个 JVM 参数。
rem %* 原样透传：-p 里的空格与引号交给 Java 解析，cmd 不二次解释。
rem Windows 不加 -Djava.security.egd（/dev/urandom 不存在）。
"%JAVACMD%" -server -Xms1g -Xmx1g -XX:+HeapDumpOnOutOfMemoryError "-XX:HeapDumpPath=%DATAX_HOME%\log" %JVM_EXTRA% %DEBUG_OPTS% -Dfile.encoding=UTF-8 -Dlogback.statusListenerClass=ch.qos.logback.core.status.NopStatusListener "-Ddatax.home=%DATAX_HOME%" "-Dlogback.configurationFile=%DATAX_HOME%\conf\logback.xml" -classpath "%CORE_JAR%" com.alibaba.datax.core.boot.Bootstrap %*
exit /b %ERRORLEVEL%