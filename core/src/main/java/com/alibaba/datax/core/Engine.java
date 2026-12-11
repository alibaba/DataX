package com.alibaba.datax.core;

import com.alibaba.datax.common.element.ColumnCast;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.spi.ErrorCode;
import com.alibaba.datax.common.statistics.PerfTrace;
import com.alibaba.datax.common.statistics.VMInfo;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.MessageSource;
import com.alibaba.datax.core.job.JobContainer;
import com.alibaba.datax.core.taskgroup.TaskGroupContainer;
import com.alibaba.datax.core.util.ConfigParser;
import com.alibaba.datax.core.util.ConfigurationValidate;
import com.alibaba.datax.core.util.ExceptionTracker;
import com.alibaba.datax.core.util.FrameworkErrorCode;
import com.alibaba.datax.core.util.container.CoreConstant;
import com.alibaba.datax.core.util.container.LoadUtil;
import org.apache.commons.cli.BasicParser;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.Options;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Engine是DataX入口类，该类负责初始化Job或者Task的运行容器，并运行插件的Job或者Task逻辑
 */
public class Engine {
    private static final Logger LOG = LoggerFactory.getLogger(Engine.class);
    private static MessageSource messageSource() {
        // 懒加载：bundle 不能在静态初始化阶段就绑定，否则
        // Engine 里的 MessageSource.init() 还没跑，locale 就被冻结成 JVM 默认值。
        return MessageSource.loadResourceBundle(Engine.class);
    }

    private static String RUNTIME_MODE;

    /* check job model (job/task) first */
    public void start(Configuration allConf) {

        // 绑定column转换信息
        ColumnCast.bind(allConf);

        /**
         * 初始化PluginLoader，可以获取各种插件配置
         */
        LoadUtil.bind(allConf);

        boolean isJob = !("taskGroup".equalsIgnoreCase(allConf
                .getString(CoreConstant.DATAX_CORE_CONTAINER_MODEL)));
        if (isJob) {
            startJob(allConf);
        } else {
            startTaskGroup(allConf);
        }
    }

    /**
     * job 模式：job.content 是数组，每个元素是一对独立的 reader->writer 同步任务。
     * 单元素时保持原有行为；多元素时在同一 JVM 内按数组顺序串行运行，
     * 每个元素独享一个 JobContainer（各自的 init/split/schedule/post 与统计隔离）。
     * 注意 job 级配置（setting/preHandler/postHandler/hooks）对每个 content 各生效一次。
     */
    private void startJob(Configuration allConf) {
        List<Configuration> contents = allConf.getListConfiguration(CoreConstant.DATAX_JOB_CONTENT);
        if (contents == null || contents.isEmpty()) {
            throw DataXException.asDataXException(FrameworkErrorCode.CONFIG_ERROR,
                    messageSource().message("engine.job_content_empty"));
        }

        if (contents.size() == 1) {
            startSingleJob(allConf);
            return;
        }

        int total = contents.size();
        boolean continueOnError = allConf.getBool(
                CoreConstant.DATAX_JOB_SETTING_MULTIJOB_CONTINUEONERROR, false);
        LOG.info(messageSource().message("engine.multi_job_start", total, continueOnError));

        List<Integer> failedIndexes = new ArrayList<Integer>();
        for (int i = 0; i < total; i++) {
            Configuration content = contents.get(i);
            // getListConfiguration 返回的已是脱离原配置的副本；clone 保证 job 级配置互不影响
            Configuration subConf = allConf.clone();
            subConf.set(CoreConstant.DATAX_JOB_CONTENT, Collections.singletonList(content));

            LOG.info(messageSource().message("engine.multi_job_item_start", i + 1, total,
                    content.getString("reader.name"), content.getString("writer.name")));
            // PerfTrace 是 JVM 级单例：每个子 job 开始前重置，避免 perf 统计跨 job 累加
            PerfTrace.reset();
            try {
                startSingleJob(subConf);
                LOG.info(messageSource().message("engine.multi_job_item_success", i + 1, total));
            } catch (Throwable e) {
                failedIndexes.add(i);
                LOG.error(messageSource().message("engine.multi_job_item_failed", i + 1, total), e);
                if (!continueOnError) {
                    // 缺省 fail-fast：第一个失败即终止，沿用原异常的错误码与退出码
                    if (e instanceof DataXException) {
                        throw (DataXException) e;
                    }
                    throw DataXException.asDataXException(FrameworkErrorCode.RUNTIME_ERROR, e);
                }
            }
        }

        if (!failedIndexes.isEmpty()) {
            throw DataXException.asDataXException(FrameworkErrorCode.RUNTIME_ERROR,
                    messageSource().message("engine.multi_job_partial_failure",
                            failedIndexes.size(), total, failedIndexes.toString()));
        }
        LOG.info(messageSource().message("engine.multi_job_all_success", total));
    }

    private void startSingleJob(Configuration allConf) {
        //JobContainer会在schedule后再行进行设置和调整值
        allConf.set(CoreConstant.DATAX_CORE_CONTAINER_JOB_MODE, RUNTIME_MODE);
        JobContainer container = new JobContainer(allConf);
        long instanceId = allConf.getLong(
                CoreConstant.DATAX_CORE_CONTAINER_JOB_ID, 0);
        bindPerfTrace(allConf, true, instanceId, -1, 0);
        container.start();
    }

    private void startTaskGroup(Configuration allConf) {
        TaskGroupContainer container = new TaskGroupContainer(allConf);
        long instanceId = allConf.getLong(
                CoreConstant.DATAX_CORE_CONTAINER_JOB_ID);
        int taskGroupId = allConf.getInt(
                CoreConstant.DATAX_CORE_CONTAINER_TASKGROUP_ID);
        int channelNumber = allConf.getInt(
                CoreConstant.DATAX_CORE_CONTAINER_TASKGROUP_CHANNEL);
        bindPerfTrace(allConf, false, instanceId, taskGroupId, channelNumber);
        container.start();
    }

    private void bindPerfTrace(Configuration allConf, boolean isJob, long instanceId,
                               int taskGroupId, int channelNumber) {
        //缺省打开perfTrace
        boolean traceEnable = allConf.getBool(CoreConstant.DATAX_CORE_CONTAINER_TRACE_ENABLE, true);
        boolean perfReportEnable = allConf.getBool(CoreConstant.DATAX_CORE_REPORT_DATAX_PERFLOG, true);

        //standalone模式的 datax shell任务不进行汇报
        if (instanceId == -1) {
            perfReportEnable = false;
        }

        Configuration jobInfoConfig = allConf.getConfiguration(CoreConstant.DATAX_JOB_JOBINFO);
        //初始化PerfTrace
        PerfTrace perfTrace = PerfTrace.getInstance(isJob, instanceId, taskGroupId, traceEnable);
        perfTrace.setJobInfo(jobInfoConfig, perfReportEnable, channelNumber);
    }


    // 注意屏蔽敏感信息
    public static String filterJobConfiguration(final Configuration configuration) {
        Configuration jobConfWithSetting = configuration.getConfiguration("job").clone();

        Configuration jobContent = jobConfWithSetting.getConfiguration("content");

        filterSensitiveConfiguration(jobContent);

        jobConfWithSetting.set("content",jobContent);

        return jobConfWithSetting.beautify();
    }

    public static Configuration filterSensitiveConfiguration(Configuration configuration){
        Set<String> keys = configuration.getKeys();
        for (final String key : keys) {
            boolean isSensitive = StringUtils.endsWithIgnoreCase(key, "password")
                    || StringUtils.endsWithIgnoreCase(key, "accessKey");
            if (isSensitive && configuration.get(key) instanceof String) {
                configuration.set(key, configuration.getString(key).replaceAll(".", "*"));
            }
        }
        return configuration;
    }

    public static void entry(final String[] args) throws Throwable {
        Options options = new Options();
        options.addOption("job", true, "Job config.");
        options.addOption("jobid", true, "Job unique id.");
        options.addOption("mode", true, "Job runtime mode.");

        BasicParser parser = new BasicParser();
        CommandLine cl = parser.parse(options, args);

        String jobPath = cl.getOptionValue("job");

        // 如果用户没有明确指定jobid, 则 datax.py 会指定 jobid 默认值为-1
        String jobIdString = cl.getOptionValue("jobid");
        RUNTIME_MODE = cl.getOptionValue("mode");

        Configuration configuration = ConfigParser.parse(jobPath);
        // 绑定i18n信息
        MessageSource.init(configuration);
        MessageSource.reloadResourceBundle(Configuration.class);

        long jobId;
        if (!"-1".equalsIgnoreCase(jobIdString)) {
            jobId = Long.parseLong(jobIdString);
        } else {
            // only for dsc & ds & datax 3 update
            String dscJobUrlPatternString = "/instance/(\\d{1,})/config.xml";
            String dsJobUrlPatternString = "/inner/job/(\\d{1,})/config";
            String dsTaskGroupUrlPatternString = "/inner/job/(\\d{1,})/taskGroup/";
            List<String> patternStringList = Arrays.asList(dscJobUrlPatternString,
                    dsJobUrlPatternString, dsTaskGroupUrlPatternString);
            jobId = parseJobIdFromUrl(patternStringList, jobPath);
        }

        boolean isStandAloneMode = "standalone".equalsIgnoreCase(RUNTIME_MODE);
        if (!isStandAloneMode && jobId == -1) {
            // 如果不是 standalone 模式，那么 jobId 一定不能为-1
            throw DataXException.asDataXException(FrameworkErrorCode.CONFIG_ERROR,
                    messageSource().message("engine.config_error_jobid"));
        }
        configuration.set(CoreConstant.DATAX_CORE_CONTAINER_JOB_ID, jobId);

        //打印vmInfo
        VMInfo vmInfo = VMInfo.getVmInfo();
        if (vmInfo != null) {
            LOG.info(vmInfo.toString());
        }

        LOG.info("\n" + Engine.filterJobConfiguration(configuration) + "\n");

        LOG.debug(configuration.toJSON());

        ConfigurationValidate.doValidate(configuration);
        Engine engine = new Engine();
        engine.start(configuration);
    }


    /**
     * -1 表示未能解析到 jobId
     *
     *  only for dsc & ds & datax 3 update
     */
    private static long parseJobIdFromUrl(List<String> patternStringList, String url) {
        long result = -1;
        for (String patternString : patternStringList) {
            result = doParseJobIdFromUrl(patternString, url);
            if (result != -1) {
                return result;
            }
        }
        return result;
    }

    private static long doParseJobIdFromUrl(String patternString, String url) {
        Pattern pattern = Pattern.compile(patternString);
        Matcher matcher = pattern.matcher(url);
        if (matcher.find()) {
            return Long.parseLong(matcher.group(1));
        }

        return -1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = 0;
        try {
            Engine.entry(args);
        } catch (Throwable e) {
            exitCode = 1;
            LOG.error(messageSource().message("engine.exception_trace",
                    ExceptionTracker.trace(e)));

            if (e instanceof DataXException) {
                DataXException tempException = (DataXException) e;
                ErrorCode errorCode = tempException.getErrorCode();
                if (errorCode instanceof FrameworkErrorCode) {
                    FrameworkErrorCode tempErrorCode = (FrameworkErrorCode) errorCode;
                    exitCode = tempErrorCode.toExitValue();
                }
            }

            System.exit(exitCode);
        }
        System.exit(exitCode);
    }

}
