package com.alibaba.datax.common.util;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;

import java.math.BigInteger;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.util.*;

/**
 * 提供通用的根据数字范围、字符串范围等进行切分的通用功能.
 */
public final class RangeSplitUtil {

    /** Splits an ASCII range in binary lexical order; intermediate points may contain zero bytes. */
    public static String[] doAsciiStringSplit(String left, String right, int expectSliceNumber) {
        int radix = 128;
        BigInteger leftValue = stringToBigInteger(left, radix);
        BigInteger rightValue = stringToBigInteger(right, radix);
        int width = Math.max(left.length(), right.length());
        BigInteger radixValue = BigInteger.valueOf(radix);

        // Align the most significant characters. Right-padding with zero bytes
        // makes numeric ordering follow ASCII lexical ordering for mixed lengths.
        BigInteger[] tempResult = doBigIntegerSplit(
                leftValue.multiply(radixValue.pow(width - left.length())),
                rightValue.multiply(radixValue.pow(width - right.length())), expectSliceNumber);
        String[] result = new String[tempResult.length];

        // Preserve the original endpoints; only intermediate points use the aligned width.
        result[0] = left;
        result[tempResult.length - 1] = right;

        for (int i = 1, len = tempResult.length - 1; i < len; i++) {
            // Decoding must retain the width, including any leading zero bytes.
            result[i] = StringUtils.leftPad(bigIntegerToString(tempResult[i], radix), width, '\0');
        }

        return result;
    }


    public static long[] doLongSplit(long left, long right, int expectSliceNumber) {
        BigInteger[] result = doBigIntegerSplit(BigInteger.valueOf(left),
                BigInteger.valueOf(right), expectSliceNumber);
        long[] returnResult = new long[result.length];
        for (int i = 0, len = result.length; i < len; i++) {
            returnResult[i] = result[i].longValue();
        }
        return returnResult;
    }

    public static BigInteger[] doBigIntegerSplit(BigInteger left, BigInteger right, int expectSliceNumber) {
        if (expectSliceNumber < 1) {
            throw new IllegalArgumentException(String.format(
                    "切分份数不能小于1. 此处:expectSliceNumber=[%s].", expectSliceNumber));
        }

        if (null == left || null == right) {
            throw new IllegalArgumentException(String.format(
                    "对 BigInteger 进行切分时，其左右区间不能为 null. 此处:left=[%s],right=[%s].", left, right));
        }

        if (left.compareTo(right) == 0) {
            return new BigInteger[]{left, right};
        } else {
            // 调整大小顺序，确保 left < right
            if (left.compareTo(right) > 0) {
                BigInteger temp = left;
                left = right;
                right = temp;
            }

            //left < right
            BigInteger endAndStartGap = right.subtract(left);

            BigInteger step = endAndStartGap.divide(BigInteger.valueOf(expectSliceNumber));
            BigInteger remainder = endAndStartGap.remainder(BigInteger.valueOf(expectSliceNumber));

            //remainder 不可能超过expectSliceNumber,所以不需要检查remainder的 Integer 的范围

            // 这里不能 step.intValue()==0，因为可能溢出
            if (step.compareTo(BigInteger.ZERO) == 0) {
                expectSliceNumber = remainder.intValue();
            }

            BigInteger[] result = new BigInteger[expectSliceNumber + 1];
            result[0] = left;
            result[expectSliceNumber] = right;

            BigInteger lowerBound;
            BigInteger upperBound = left;
            for (int i = 1; i < expectSliceNumber; i++) {
                lowerBound = upperBound;
                upperBound = lowerBound.add(step);
                upperBound = upperBound.add((remainder.compareTo(BigInteger.valueOf(i)) >= 0)
                        ? BigInteger.ONE : BigInteger.ZERO);
                result[i] = upperBound;
            }

            return result;
        }
    }

    /**
     * 按时间区间切分，返回可用于 SQL 区间条件的端点字符串数组（长度 = 切分份数 + 1）。
     * <p>
     * 先把左右端点换算成毫秒数，复用 {@link #doBigIntegerSplit} 做均分，再把中间端点格式化为
     * {@code yyyy-MM-dd HH:mm:ss}。最后一个端点是末段条件 {@code pk <= 上界} 的上界，必须保留
     * 真实 right 的全精度值：毫秒均分 + 秒级格式化都会截断亚秒精度，若直接拿截断值当上界，
     * {@code (截断值, right]} 区间的数据会在所有分片里都读不到。
     * <p>
     * 秒级格式化可能让相邻端点落到同一秒，这里去掉相邻重复端点以避免产生空分片，但始终保留
     * 首尾两个端点，保证返回长度 >= 2（与数值/字符串切分一致，min==max 时退化为单个闭区间）。
     *
     * @param left              区间左端点（最小值），不可为 null
     * @param right             区间右端点（最大值），不可为 null
     * @param expectSliceNumber 期望切分份数，必须 >= 1
     */
    public static String[] doTimestampSplit(Timestamp left, Timestamp right, int expectSliceNumber) {
        if (null == left || null == right) {
            throw new IllegalArgumentException(String.format(
                    "对 Timestamp 进行切分时，其左右区间不能为 null. 此处:left=[%s],right=[%s].", left, right));
        }
        // 调整大小顺序，确保 left <= right
        if (left.after(right)) {
            Timestamp temp = left;
            left = right;
            right = temp;
        }

        BigInteger[] points = doBigIntegerSplit(BigInteger.valueOf(left.getTime()),
                BigInteger.valueOf(right.getTime()), expectSliceNumber);

        SimpleDateFormat format = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        String[] formatted = new String[points.length];
        for (int i = 0; i < points.length - 1; i++) {
            formatted[i] = format.format(new Timestamp(points[i].longValue()));
        }
        // 末段上界保留真实 max 的全精度值，避免截断丢数据
        formatted[points.length - 1] = timestampToSqlString(right);

        // 去掉相邻重复端点（秒级截断所致），始终保留首尾，保证长度 >= 2
        List<String> merged = new ArrayList<String>(formatted.length);
        for (int i = 0; i < formatted.length; i++) {
            if (i == 0 || i == formatted.length - 1
                    || !formatted[i].equals(merged.get(merged.size() - 1))) {
                merged.add(formatted[i]);
            }
        }
        return merged.toArray(new String[0]);
    }

    /**
     * Timestamp 转 SQL 字面量字符串：保留亚秒精度，小数部分为 0 时不追加 .0。
     */
    private static String timestampToSqlString(Timestamp timestamp) {
        String tsString = timestamp.toString();
        if (tsString.endsWith(".0")) {
            tsString = tsString.substring(0, tsString.length() - 2);
        }
        return tsString;
    }

    private static void checkIfBetweenRange(int value, int left, int right) {
        if (value < left || value > right) {
            throw new IllegalArgumentException(String.format("parameter can not <[%s] or >[%s].",
                    left, right));
        }
    }

    /**
     * 由于只支持 ascii 码对应字符，所以radix 范围为[1,128]
     */
    public static BigInteger stringToBigInteger(String aString, int radix) {
        if (null == aString) {
            throw new IllegalArgumentException("参数 bigInteger 不能为空.");
        }

        checkIfBetweenRange(radix, 1, 128);

        BigInteger result = BigInteger.ZERO;
        BigInteger radixBigInteger = BigInteger.valueOf(radix);

        int tempChar;
        int k = 0;

        for (int i = aString.length() - 1; i >= 0; i--) {
            tempChar = aString.charAt(i);
            if (tempChar >= 128) {
                throw new IllegalArgumentException(String.format("根据字符串进行切分时仅支持 ASCII 字符串，而字符串:[%s]非 ASCII 字符串.", aString));
            }
            result = result.add(BigInteger.valueOf(tempChar).multiply(radixBigInteger.pow(k)));
            k++;
        }

        return result;
    }

    /**
     * 把BigInteger 转换为 String.注意：radix 和 basic 范围都为[1,128], radix + basic 的范围也必须在[1,128].
     */
    private static String bigIntegerToString(BigInteger bigInteger, int radix) {
        if (null == bigInteger) {
            throw new IllegalArgumentException("参数 bigInteger 不能为空.");
        }

        checkIfBetweenRange(radix, 1, 128);

        StringBuilder resultStringBuilder = new StringBuilder();

        List<Integer> list = new ArrayList<Integer>();
        BigInteger radixBigInteger = BigInteger.valueOf(radix);
        BigInteger currentValue = bigInteger;

        BigInteger quotient = currentValue.divide(radixBigInteger);
        while (quotient.compareTo(BigInteger.ZERO) > 0) {
            list.add(currentValue.remainder(radixBigInteger).intValue());
            currentValue = currentValue.divide(radixBigInteger);
            quotient = currentValue;
        }
        Collections.reverse(list);

        if (list.isEmpty()) {
            list.add(0, bigInteger.remainder(radixBigInteger).intValue());
        }

        Map<Integer, Character> map = new HashMap<Integer, Character>();
        for (int i = 0; i < radix; i++) {
            map.put(i, (char) (i));
        }

//        String msg = String.format("%s 转为 %s 进制，结果为：%s", bigInteger.longValue(), radix, list);
//        System.out.println(msg);

        for (Integer aList : list) {
            resultStringBuilder.append(map.get(aList));
        }

        return resultStringBuilder.toString();
    }

    /**
     * 获取字符串中的最小字符和最大字符（依据 ascii 进行判断）.要求字符串必须非空，并且为 ascii 字符串.
     * 返回的Pair，left=最小字符，right=最大字符.
     */
    public static Pair<Character, Character> getMinAndMaxCharacter(String aString) {
        if (!isPureAscii(aString)) {
            throw new IllegalArgumentException(String.format("根据字符串进行切分时仅支持 ASCII 字符串，而字符串:[%s]非 ASCII 字符串.", aString));
        }

        char min = aString.charAt(0);
        char max = min;

        char temp;
        for (int i = 1, len = aString.length(); i < len; i++) {
            temp = aString.charAt(i);
            min = min < temp ? min : temp;
            max = max > temp ? max : temp;
        }

        return new ImmutablePair<Character, Character>(min, max);
    }

    private static boolean isPureAscii(String aString) {
        if (null == aString) {
            return false;
        }

        for (int i = 0, len = aString.length(); i < len; i++) {
            char ch = aString.charAt(i);
            if (ch >= 127 || ch < 0) {
                return false;
            }
        }
        return true;
    }


    /**
     * List拆分工具函数，主要用于reader插件的split拆分逻辑
     * */
    public static <T> List<List<T>> doListSplit(List<T> objects, int adviceNumber) {
        List<List<T>> splitLists = new ArrayList<List<T>>();
        if (null == objects) {
            return splitLists;
        }
        long[] splitPoint = RangeSplitUtil.doLongSplit(0, objects.size(), adviceNumber);
        for (int startIndex = 0; startIndex < splitPoint.length - 1; startIndex++) {
            List<T> objectsForTask = new ArrayList<T>();
            int endIndex = startIndex + 1;
            for (long i = splitPoint[startIndex]; i < splitPoint[endIndex]; i++) {
                objectsForTask.add(objects.get((int) i));
            }
            if (!objectsForTask.isEmpty()) {
                splitLists.add(objectsForTask);
            }
        }
        return splitLists;
    }

}
