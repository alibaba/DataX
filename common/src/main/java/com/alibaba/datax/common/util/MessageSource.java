package com.alibaba.datax.common.util;

import java.text.MessageFormat;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.MissingResourceException;
import java.util.ResourceBundle;
import java.util.TimeZone;

import org.apache.commons.lang3.LocaleUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class MessageSource {
    private static final Logger LOG = LoggerFactory.getLogger(MessageSource.class);

    /**
     * 内置默认 locale。
     * 以前这个值写死在 init() 的 getString 默认参数里。
     */
    public static final Locale DEFAULT_LOCALE = LocaleUtils.toLocale("zh_CN");

    private static Map<String, ResourceBundle> resourceBundleCache = new HashMap<String, ResourceBundle>();

    /**
     * package -> 真正存在的 LocalStrings baseName 的解析缓存。
     */
    private static Map<String, String> baseNameCache = new HashMap<String, String>();
    /**
     * 缓存 key 带上 locale，避免先加载的 bundle 把语言锁死。
     * 例如某个插件在 MessageSource.init() 之前就静态初始化了 bundle，
     * 之后 Engine 设置成 en_US 也不会生效。
     */
    public static Locale locale = null;
    public static TimeZone timeZone = null;
    private ResourceBundle resourceBundle = null;

    private MessageSource(ResourceBundle resourceBundle) {
        this.resourceBundle = resourceBundle;
    }

    /**
     * @param baseName
     *            demo: javax.servlet.http.LocalStrings
     * 
     * @throws MissingResourceException
     *             - if no resource bundle for the specified base name can be
     *             found
     * */
    public static MessageSource loadResourceBundle(String baseName) {
        return loadResourceBundle(baseName, MessageSource.locale,
                MessageSource.timeZone);
    }

    /**
     * @param clazz
     *            根据其获取package name。若该 package 下没有 LocalStrings，
     *            会逐级向上查找父 package，例如
     *            com.alibaba.datax.core.job 会回退到 com.alibaba.datax.core。
     * */
    public static <T> MessageSource loadResourceBundle(Class<T> clazz) {
        return loadResourceBundle(resolveBaseName(clazz), MessageSource.locale,
                MessageSource.timeZone);
    }

    /**
     * 按 package 逐级向上找到一个真正存在的 LocalStrings，
     * 都找不到时返回原来的 package（保持原有 MissingResourceException 行为）。
     * 结果按 package 缓存，避免每次取文案都重新探测一遍。
     */
    private static <T> String resolveBaseName(Class<T> clazz) {
        String baseName = clazz.getPackage().getName();
        String resolved = MessageSource.baseNameCache.get(baseName);
        if (null != resolved) {
            return resolved;
        }
        ClassLoader clazzLoader = Thread.currentThread()
                .getContextClassLoader();
        Locale probeLocale = null == MessageSource.locale
                ? Locale.getDefault() : MessageSource.locale;
        String candidate = baseName;
        while (StringUtils.isNotBlank(candidate)) {
            if (null != findBundle("%s.LocalStrings", candidate, probeLocale, clazzLoader)) {
                MessageSource.baseNameCache.put(baseName, candidate);
                return candidate;
            }
            int idx = candidate.lastIndexOf('.');
            candidate = idx < 0 ? null : candidate.substring(0, idx);
        }
        return baseName;
    }

    private static ResourceBundle findBundle(String pattern, String baseName,
            Locale locale, ClassLoader clazzLoader) {
        try {
            return ResourceBundle.getBundle(String.format(pattern, baseName),
                    locale, clazzLoader);
        } catch (MissingResourceException e) {
            return null;
        }
    }

    /**
     * @param clazz
     *            根据其获取package name
     * */
    public static <T> MessageSource loadResourceBundle(Class<T> clazz,
            Locale locale, TimeZone timeZone) {
        return loadResourceBundle(resolveBaseName(clazz), locale,
                timeZone);
    }

    /**
     * warn: 
     *   ok: ResourceBundle.getBundle("xxx.LocalStrings", Locale.getDefault(), LoadUtil.getJarLoader(PluginType.WRITER, "odpswriter"))
     *   error: ResourceBundle.getBundle("xxx.LocalStrings", Locale.getDefault(), LoadUtil.getJarLoader(PluginType.WRITER, "odpswriter"))
     * @param baseName
     *            demo: javax.servlet.http.LocalStrings
     * 
     * @throws MissingResourceException
     *             - if no resource bundle for the specified base name can be
     *             found
     *             
     * */
    public static MessageSource loadResourceBundle(String baseName,
            Locale locale, TimeZone timeZone) {
        ResourceBundle resourceBundle = null;
        if (null == locale) {
            locale = LocaleUtils.toLocale("en_US");
        }
        if (null == timeZone) {
            timeZone = TimeZone.getDefault();
        }
        String resourceBaseName = String.format("%s.LocalStrings", baseName);
        LOG.debug(
                "initEnvironment MessageSource.locale[{}], MessageSource.timeZone[{}]",
                MessageSource.locale, MessageSource.timeZone);
        LOG.debug(
                "loadResourceBundle with locale[{}], timeZone[{}], baseName[{}]",
                locale, timeZone, resourceBaseName);
        // 缓存 key 必须带 locale：否则先被加载的 bundle 会让后续 setEnvironment 失效
        String cacheKey = locale.toString() + '|' + resourceBaseName;
        if (!MessageSource.resourceBundleCache.containsKey(cacheKey)) {
            ClassLoader clazzLoader = Thread.currentThread()
                    .getContextClassLoader();
            LOG.debug("loadResourceBundle classLoader:{}", clazzLoader);
            resourceBundle = ResourceBundle.getBundle(resourceBaseName, locale,
                    clazzLoader);
            MessageSource.resourceBundleCache.put(cacheKey, resourceBundle);
        } else {
            resourceBundle = MessageSource.resourceBundleCache.get(cacheKey);
        }

        return new MessageSource(resourceBundle);
    }
    
    public static <T> boolean unloadResourceBundle(Class<T> clazz) {
        String baseName = clazz.getPackage().getName();
        String resourceBaseName = String.format("%s.LocalStrings", baseName);
        boolean removed = false;
        // 缓存 key 形如 "zh_CN|com.alibaba.datax.core.LocalStrings"
        for (String cacheKey : MessageSource.resourceBundleCache.keySet().toArray(
                new String[0])) {
            if (cacheKey.endsWith('|' + resourceBaseName)) {
                MessageSource.resourceBundleCache.remove(cacheKey);
                removed = true;
            }
        }
        return removed;
    }
    
    public static <T> MessageSource reloadResourceBundle(Class<T> clazz) {
        MessageSource.unloadResourceBundle(clazz);
        return MessageSource.loadResourceBundle(clazz);
    }

    public static void setEnvironment(Locale locale, TimeZone timeZone) {
        // warn: 设置默认?  @2018.03.21 将此处注释移除，否则在国际化多时区下会遇到问题
        Locale.setDefault(locale);
        TimeZone.setDefault(timeZone);
        MessageSource.locale = locale;
        MessageSource.timeZone = timeZone;
        LOG.info("use Locale: {} timeZone: {}", locale, timeZone);
    }

    public static void init(final Configuration configuration) {
        // locale 取值优先级：
        //   1) -Ddatax.locale=en_US （系统属性，不用改 job.json）
        //   2) job.json 里的 common.column.locale
        //   3) 内置默认 zh_CN —— 保持和历史行为一致，
        //      避免在英文 JVM 上默默把日志语言改掉、影响下游解析日志的脚本。
        Locale locale2Set = DEFAULT_LOCALE;
        String localeStr = System.getProperty("datax.locale");
        if (StringUtils.isBlank(localeStr)) {
            localeStr = configuration.getString("common.column.locale");
        }
        if (StringUtils.isNotBlank(localeStr)) {
            try {
                locale2Set = LocaleUtils.toLocale(localeStr);
            } catch (Exception e) {
                LOG.warn("ignored locale parse exception: {}", e.getMessage());
            }
        }

        TimeZone timeZone2Set = TimeZone.getDefault();
        String timeZoneStr = configuration.getString("common.column.timeZone");// 默认操作系统的
        if (StringUtils.isNotBlank(timeZoneStr)) {
            try {
                timeZone2Set = TimeZone.getTimeZone(timeZoneStr);
            } catch (Exception e) {
                LOG.warn("ignored timezone parse exception: {}", e.getMessage());
            }
        }

        LOG.info("JVM TimeZone: {}, Locale: {}", timeZone2Set.getID(), locale2Set);
        MessageSource.setEnvironment(locale2Set, timeZone2Set);
    }

    public static void clearCache() {
        MessageSource.resourceBundleCache.clear();
        MessageSource.baseNameCache.clear();
    }

    public String message(String code) {
        return this.messageWithDefaultMessage(code, null);
    }

    public String message(String code, String args1) {
        return this.messageWithDefaultMessage(code, null,
                new Object[] { args1 });
    }

    public String message(String code, String args1, String args2) {
        return this.messageWithDefaultMessage(code, null, new Object[] { args1,
                args2 });
    }

    public String message(String code, String args1, String args2, String args3) {
        return this.messageWithDefaultMessage(code, null, new Object[] { args1,
                args2, args3 });
    }

    // 上面几个重载可以应对大多数情况, 避免使用这个可以提高性能的
    public String message(String code, Object... args) {
        return this.messageWithDefaultMessage(code, null, args);
    }

    public String messageWithDefaultMessage(String code, String defaultMessage) {
        return this.messageWithDefaultMessage(code, defaultMessage,
                new Object[] {});
    }

    /**
     * @param args
     *            MessageFormat会依次调用对应对象的toString方法
     * */
    public String messageWithDefaultMessage(String code, String defaultMessage,
            Object... args) {
        String messageStr = null;
        try {
            messageStr = this.resourceBundle.getString(code);
        } catch (MissingResourceException e) {
            messageStr = defaultMessage;
        }
        if (null != messageStr && null != args && args.length > 0) {
            // warn: see loadResourceBundle set default locale
            return MessageFormat.format(messageStr, args);
        } else {
            return messageStr;
        }

    }
}
