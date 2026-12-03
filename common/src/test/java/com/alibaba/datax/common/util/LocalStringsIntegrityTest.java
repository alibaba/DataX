package com.alibaba.datax.common.util;

import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.MissingResourceException;
import java.util.Properties;
import java.util.ResourceBundle;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * 保护 i18n 资源文件不被写坏。
 *
 * <p>历史上出现过几类问题，这类问题肉眼很难发现，但会让用户直接看到乱码：
 * <ul>
 *   <li>把原生 UTF-8 字节写进 .properties（.properties 规定只能是 ASCII + \\uXXXX）</li>
 *   <li>同一个文件里同一个 key 定义两遍（转义块 + 原生块），后者覆盖前者</li>
 *   <li>两个 key 粘在同一行，导致后一个 key 丢失</li>
 *   <li>提交 0 字节的占位文件</li>
 * </ul>
 */
public class LocalStringsIntegrityTest {

    /** .properties 里合法的字符：可打印 ASCII + 制表符。 */
    private static final Pattern ILLEGAL_BYTES = Pattern.compile("[\\x80-\\xFF]");

    /** 形如 xxx.yyy= 的 key 起始标记。 */
    private static final Pattern KEY_START = Pattern.compile("^[A-Za-z][A-Za-z0-9_]*(?:\\.[A-Za-z0-9_]+)+=");

    /** 找到所有 classpath 上的 LocalStrings*.properties。 */
    private static List<String> resourceNames() throws IOException {
        List<String> names = new ArrayList<String>();
        Enumeration<URL> roots = Thread.currentThread().getContextClassLoader()
                .getResources("");
        while (roots.hasMoreElements()) {
            URL url = roots.nextElement();
            if (!"file".equals(url.getProtocol())) {
                continue;
            }
            collect(new File(url.getPath()), "com/alibaba/datax", names);
        }
        return names;
    }

    private static void collect(File dir, String pkgPath, List<String> out) {
        File target = new File(dir, pkgPath);
        if (!target.isDirectory()) {
            return;
        }
        File[] children = target.listFiles();
        if (null == children) {
            return;
        }
        for (File child : children) {
            String name = child.getName();
            if (child.isDirectory()) {
                collect(dir, pkgPath + "/" + name, out);
            } else if (name.startsWith("LocalStrings") && name.endsWith(".properties")) {
                out.add(pkgPath + "/" + name);
            }
        }
    }

    @Test
    public void localStringsMustBePureAscii() throws IOException {
        List<String> violations = new ArrayList<String>();
        for (String name : resourceNames()) {
            InputStream in = Thread.currentThread().getContextClassLoader()
                    .getResourceAsStream(name);
            if (null == in) {
                continue;
            }
            try {
                byte[] bytes = readAll(in);
                String text = new String(bytes, "ISO-8859-1");
                if (ILLEGAL_BYTES.matcher(text).find()) {
                    violations.add(name);
                }
            } finally {
                in.close();
            }
        }
        Assert.assertTrue(
                "以下 properties 文件含有非 ASCII 原始字节，必须写成 \\uXXXX 转义：" + violations,
                violations.isEmpty());
    }

    @Test
    public void localStringsMustNotContainDuplicateOrGluedKeys() throws IOException {
        List<String> duplicates = new ArrayList<String>();
        List<String> glued = new ArrayList<String>();
        List<String> empty = new ArrayList<String>();
        ClassLoader cl = Thread.currentThread().getContextClassLoader();

        for (String name : resourceNames()) {
            InputStream in = cl.getResourceAsStream(name);
            if (null == in) {
                continue;
            }
            Properties props = new Properties();
            try {
                props.load(in);
            } finally {
                in.close();
            }
            if (props.isEmpty()) {
                empty.add(name);
                continue;
            }

            // 用 latin-1 读回原始文本，检查重复 key 与粘连
            InputStream raw = cl.getResourceAsStream(name);
            String text;
            try {
                text = new String(readAll(raw), "ISO-8859-1");
            } finally {
                raw.close();
            }
            Set<String> seen = new HashSet<String>();
            for (String line : text.split("\n")) {
                String trimmed = line.trim();
                if (trimmed.isEmpty() || trimmed.charAt(0) == '#'
                        || trimmed.charAt(0) == '!') {
                    continue;
                }
                int eq = trimmed.indexOf('=');
                if (eq < 0) {
                    continue;
                }
                String key = trimmed.substring(0, eq).trim();
                if (!seen.add(key)) {
                    duplicates.add(name + " -> " + key);
                }
                // 一行里出现第二个 key= 说明两行粘在一起了
                String value = trimmed.substring(eq + 1);
                for (int i = 1; i < value.length(); i++) {
                    if (KEY_START.matcher(value.substring(i)).find()
                            && (value.charAt(i - 1) == '}'
                                    || value.charAt(i - 1) == ':'
                                    || value.charAt(i - 1) == '.')) {
                        glued.add(name + " -> " + value.substring(i));
                        break;
                    }
                }
            }
        }

        Assert.assertTrue("以下 properties 里有重复定义的 key：" + duplicates,
                duplicates.isEmpty());
        Assert.assertTrue("以下 properties 里有粘在同一行的 key：" + glued, glued.isEmpty());
        Assert.assertTrue("以下 properties 是空文件，应该删掉：" + empty, empty.isEmpty());
    }

    /**
     * 每个 LocalStrings 的基础文件（无 locale 后缀）至少要能被解析出来；
     * 否则 ResourceBundle 会直接抛 MissingResourceException。
     */
    @Test
    public void baseBundlesMustBeLoadable() throws IOException {
        List<String> broken = new ArrayList<String>();
        Set<String> bases = new HashSet<String>();
        for (String name : resourceNames()) {
            String base = name.replaceAll("_(en_US|ja_JP|zh_CN|zh_HK|zh_TW)\\.properties$", ".properties");
            bases.add(base.substring(0, base.length() - ".properties".length()).replace('/', '.'));
        }
        for (String base : bases) {
            try {
                ResourceBundle.getBundle(base, Locale.SIMPLIFIED_CHINESE);
            } catch (MissingResourceException e) {
                broken.add(base);
            }
        }
        Assert.assertTrue("以下 bundle 无法被加载：" + broken, broken.isEmpty());
    }

    private static byte[] readAll(InputStream in) throws IOException {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        byte[] buf = new byte[4096];
        int n;
        while ((n = in.read(buf)) > 0) {
            out.write(buf, 0, n);
        }
        return out.toByteArray();
    }
}