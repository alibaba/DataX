package com.alibaba.datax.common.util;

import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ListUtil 用来校验用户配置的列是否重复/是否包含非法列（大小写可配置），
 * 是 Reader/Writer 配置预处理的公共防线。
 */
public class ListUtilTest {

    @Test
    @DisplayName("区分大小写时 a 与 A 不算重复")
    public void testMakeSureNoValueDuplicateCaseSensitive() {
        List<String> list = Arrays.asList("a", "A", "b");
        assertFalse(ListUtil.checkIfValueDuplicate(list, true));
        ListUtil.makeSureNoValueDuplicate(list, true);
    }

    @Test
    @DisplayName("忽略大小写时 a 与 A 视为重复")
    public void testMakeSureNoValueDuplicateCaseInsensitive() {
        assertTrue(ListUtil.checkIfValueDuplicate(Arrays.asList("a", "A"), false));
        DataXException e = assertThrows(DataXException.class,
                () -> ListUtil.makeSureNoValueDuplicate(Arrays.asList("a", "A"), false));
        assertEquals(CommonErrorCode.CONFIG_ERROR, e.getErrorCode());
    }

    @Test
    @DisplayName("空 List 视为配置错误")
    public void testEmptyList() {
        assertEquals(CommonErrorCode.CONFIG_ERROR,
                assertThrows(DataXException.class,
                        () -> ListUtil.checkIfValueDuplicate(Collections.<String>emptyList(), true))
                        .getErrorCode());
        assertThrows(IllegalArgumentException.class,
                () -> ListUtil.makeSureNoValueDuplicate(null, true));
        assertThrows(IllegalArgumentException.class,
                () -> ListUtil.makeSureNoValueDuplicate(Collections.<String>emptyList(), true));
    }

    @Test
    @DisplayName("单元素 List 直接通过")
    public void testSingleValue() {
        assertFalse(ListUtil.checkIfValueDuplicate(Arrays.asList("only"), true));
        ListUtil.makeSureNoValueDuplicate(Arrays.asList("only"), false);
    }

    @Test
    @DisplayName("checkIfBInA 校验子集关系，支持大小写开关")
    public void testCheckIfBInA() {
        List<String> all = Arrays.asList("id", "name", "age");
        assertTrue(ListUtil.checkIfBInA(all, Arrays.asList("id", "age"), true));
        assertFalse(ListUtil.checkIfBInA(all, Arrays.asList("id", "not-exists"), true));
        assertTrue(ListUtil.checkIfBInA(all, Arrays.asList("ID"), false));
        assertFalse(ListUtil.checkIfBInA(all, Arrays.asList("ID"), true));
    }

    @Test
    @DisplayName("makeSureBInA 对非法列抛出 CONFIG_ERROR")
    public void testMakeSureBInA() {
        DataXException e = assertThrows(DataXException.class,
                () -> ListUtil.makeSureBInA(Arrays.asList("id"), Arrays.asList("bad"), true));
        assertEquals(CommonErrorCode.CONFIG_ERROR, e.getErrorCode());
        assertThrows(IllegalArgumentException.class,
                () -> ListUtil.makeSureBInA(Collections.<String>emptyList(),
                        Arrays.asList("bad"), true));
    }

    @Test
    @DisplayName("checkIfValueSame 在单元表全为同一布尔值时返回 true")
    public void testCheckIfValueSame() {
        assertTrue(ListUtil.checkIfValueSame(Arrays.asList(true)));
        assertTrue(ListUtil.checkIfValueSame(Arrays.asList(false, false)));
        assertFalse(ListUtil.checkIfValueSame(Arrays.asList(true, false)));
        assertThrows(IllegalArgumentException.class,
                () -> ListUtil.checkIfValueSame(Collections.<Boolean>emptyList()));
    }

    @Test
    @DisplayName("valueToLowerCase 保留 null 并统一小写")
    public void testValueToLowerCase() {
        assertEquals(Arrays.asList("abc", "def", null),
                ListUtil.valueToLowerCase(Arrays.asList("ABC", "Def", null)));
        assertThrows(IllegalArgumentException.class,
                () -> ListUtil.valueToLowerCase(new ArrayList<String>()));
    }

    @Test
    @DisplayName("交集与全等判断")
    public void testSameValueHelpers() {
        assertTrue(ListUtil.checkIfHasSameValue(Arrays.asList("a", "b"), Arrays.asList("b", "c")));
        assertFalse(ListUtil.checkIfHasSameValue(Arrays.asList("a"), Arrays.asList("c")));
        assertFalse(ListUtil.checkIfHasSameValue(null, Arrays.asList("c")));

        assertTrue(ListUtil.checkIfAllSameValue(Arrays.asList("a", "b"), Arrays.asList("b", "a")));
        assertFalse(ListUtil.checkIfAllSameValue(Arrays.asList("a", "b"), Arrays.asList("a", "c")));
        assertFalse(ListUtil.checkIfAllSameValue(Arrays.asList("a", "b"), Arrays.asList("a")));
    }
}