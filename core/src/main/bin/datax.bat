@echo off
rem DataX 启动脚本（Windows cmd）。
rem
rem 只做 JVM 启动前的事：定位 DATAX_HOME、找 java、拼启动期参数、机械提取 -j/-d；
rem 其余逻辑在 com.alibaba.datax.core.boot.Bootstrap。
rem 先跑一次 --prepare-engine 补齐引擎 lib（classpath 启动时定死），再用 lib\* 起正式 JVM。
rem
rem cmd 三个坑：不开延迟展开（否则吃掉参数里的 !）；shift 不影响 %*；
rem if 后跟多条命令必须用括号块，否则第二条无条件执行。

setlocal disabledelayedexpansion
set "DATAX_HOME=%~dp0.."
for %%i in ("%DATAX_HOME%") do set "DATAX_HOME=%%~fi"

set "JAVACMD=java"
if defined JAVA_HOME if exist "%JAVA_HOME%\bin\java.exe" set "JAVACMD=%JAVA_HOME%\bin\java.exe"
if not "%JAVACMD%"=="java" goto java_ok
where java >nul 2>nul
if errorlevel 1 (
    echo [DataX] java not found. Set JAVA_HOME or add java to PATH. 1>&2
    exit /b 255
)
:java_ok

set "CORE_JAR="
for %%f in ("%DATAX_HOME%\lib\datax-core-*.jar") do if not defined CORE_JAR set "CORE_JAR=%%~ff"
if defined CORE_JAR goto core_ok
rem 不用括号块：路径里的 ')'（Program Files (x86)）会提前闭合块
echo [DataX] engine jar not found: %DATAX_HOME%\lib\datax-core-*.jar 1>&2
exit /b 255
:core_ok

set "JVM_EXTRA="
set "DEBUG_OPTS="
set "DEBUG_FLAGS=-Xdebug -Xrunjdwp:transport=dt_socket,server=y,address=9999"
set "EXPECT="

:parse
if "%~1"=="" goto prepare
set "ARG=%~1"
if defined EXPECT goto consume
rem 先按前缀分流：ARG 可能带内部引号（如 -p"-Dk=v"），整串比较容易被引号打断
if "%ARG:~0,2%"=="--" goto longopt
if "%ARG:~0,1%"=="-" goto short
shift
goto parse

:consume
if "%EXPECT%"=="jvm" set "JVM_EXTRA=%JVM_EXTRA% %ARG%"
set "EXPECT="
shift
goto parse

:longopt
if "%ARG%"=="--" goto prepare
rem 取值长选项在此列出（与 OptionParser 一致，ScriptOptionListTest 会核对）；
rem 内联 --opt=value 不吃下一个 token，无需在这里判断
if "%ARG%"=="--jvm" set "EXPECT=jvm"
if "%ARG%"=="--debug" set "DEBUG_OPTS=%DEBUG_FLAGS%"
for %%o in (jobid mode params reader writer warmup loglevel) do if "%ARG%"=="--%%o" set "EXPECT=other"
if "%ARG:~0,7%"=="--jvm=" set "JVM_EXTRA=%JVM_EXTRA% %ARG:~7%"
shift
goto parse

:short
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
if "%C%"=="V" goto shortloop
if "%C%"=="h" goto shortloop
rem 未知短字母：停止扫描，避免把 -Dx=d 这类值当成选项
goto shortdone

:shortjvm
if defined REST (
    set "JVM_EXTRA=%JVM_EXTRA% %REST%"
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

:prepare
"%JAVACMD%" -Dfile.encoding=UTF-8 "-Ddatax.home=%DATAX_HOME%" -classpath "%CORE_JAR%" com.alibaba.datax.core.boot.Bootstrap --prepare-engine %*
if errorlevel 1 exit /b %ERRORLEVEL%

rem JVM_EXTRA/DEBUG_OPTS 不加引号：要按空白拆成多个 JVM 参数。%* 原样透传。
rem Windows 不加 -Djava.security.egd（/dev/urandom 不存在）。
"%JAVACMD%" -server -Xms1g -Xmx1g -XX:+HeapDumpOnOutOfMemoryError "-XX:HeapDumpPath=%DATAX_HOME%\log" %JVM_EXTRA% %DEBUG_OPTS% -Dfile.encoding=UTF-8 -Dlogback.statusListenerClass=ch.qos.logback.core.status.NopStatusListener "-Ddatax.home=%DATAX_HOME%" "-Dlogback.configurationFile=%DATAX_HOME%\conf\logback.xml" -classpath "%DATAX_HOME%\lib\*" com.alibaba.datax.core.boot.Bootstrap %*
exit /b %ERRORLEVEL%
