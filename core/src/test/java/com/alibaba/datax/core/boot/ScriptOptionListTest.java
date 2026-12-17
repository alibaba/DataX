package com.alibaba.datax.core.boot;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * datax.bat 用显式列表识别「取值长选项」（cmd 里判断 token 是否含 = 的写法不可靠）。
 * 这里核对列表与 OptionParser 一致，新增选项忘了同步会在这里红。
 */
class ScriptOptionListTest {

    private static List<String> valueTakingLongOptions() {
        List<String> names = new ArrayList<String>();
        Matcher matcher = Pattern.compile("--([a-z]+)=").matcher(OptionParser.help());
        while (matcher.find()) {
            names.add(matcher.group(1));
        }
        return names;
    }

    @Test
    void batchListCoversEveryValueTakingOption() throws Exception {
        String bat = new String(Files.readAllBytes(Paths.get("src/main/bin/datax.bat")),
                StandardCharsets.UTF_8);
        Matcher list = Pattern.compile("for %%o in \\(([^)]*)\\)").matcher(bat);
        assertTrue(list.find(), "datax.bat 里找不到取值长选项列表");
        List<String> declared = Arrays.asList(list.group(1).trim().split("\\s+"));
        for (String name : valueTakingLongOptions()) {
            if ("jvm".equals(name)) {
                assertTrue(bat.contains("\"%ARG%\"==\"--jvm\""), "缺 --jvm 的分离值处理");
                continue;
            }
            assertTrue(declared.contains(name), "datax.bat 的取值长选项列表缺 " + name);
        }
    }

    @Test
    void batchAvoidsFragileSubstringSubstitution() throws Exception {
        String bat = new String(Files.readAllBytes(Paths.get("src/main/bin/datax.bat")),
                StandardCharsets.UTF_8);
        // %VAR:*=% 这类替换在 set 的引号里会被 cmd 解析成语法错误
        assertFalse(bat.contains(":*="), "datax.bat 使用了 cmd 下不可靠的 %VAR:*=% 写法");
    }
}