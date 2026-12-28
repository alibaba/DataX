package com.alibaba.datax.common.element;

import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.apache.commons.lang3.time.DateFormatUtils;
import org.apache.commons.lang3.time.FastDateFormat;

import java.io.UnsupportedEncodingException;
import java.text.ParseException;
import java.text.ParsePosition;
import java.util.*;

public final class ColumnCast {

	public static void bind(final Configuration configuration) {
		StringCast.init(configuration);
		DateCast.init(configuration);
		BytesCast.init(configuration);
	}

	public static Date string2Date(final StringColumn column)
			throws ParseException {
		return StringCast.asDate(column);
	}
	
	public static Date string2Date(final StringColumn column, String dateFormat)
			throws ParseException {
		return StringCast.asDate(column, dateFormat);
	}

	public static byte[] string2Bytes(final StringColumn column)
			throws UnsupportedEncodingException {
		return StringCast.asBytes(column);
	}

	public static String date2String(final DateColumn column) {
		return DateCast.asString(column);
	}

	public static String bytes2String(final BytesColumn column)
			throws UnsupportedEncodingException {
		return BytesCast.asString(column);
	}
}

class StringCast {
	static String datetimeFormat = "yyyy-MM-dd HH:mm:ss";

	static String dateFormat = "yyyy-MM-dd";

	static String timeFormat = "HH:mm:ss";

	static List<String> extraFormats = Collections.emptyList();

	static String timeZone = "GMT+8";

	private static FastDateFormat[] defaultFormatters;

	static TimeZone timeZoner;

	static String encoding = "UTF-8";

	static void init(final Configuration configuration) {
		StringCast.datetimeFormat = configuration.getString(
				"common.column.datetimeFormat", StringCast.datetimeFormat);
		StringCast.dateFormat = configuration.getString(
				"common.column.dateFormat", StringCast.dateFormat);
		StringCast.timeFormat = configuration.getString(
				"common.column.timeFormat", StringCast.timeFormat);
		StringCast.extraFormats = configuration.getList(
				"common.column.extraFormats", Collections.<String>emptyList(), String.class);

		StringCast.timeZone = configuration.getString("common.column.timeZone",
				StringCast.timeZone);
		StringCast.timeZoner = TimeZone.getTimeZone(StringCast.timeZone);

		defaultFormatters = new FastDateFormat[] {
				FastDateFormat.getInstance(datetimeFormat, timeZoner),
				FastDateFormat.getInstance(dateFormat, timeZoner),
				FastDateFormat.getInstance(timeFormat, timeZoner)
		};

		StringCast.encoding = configuration.getString("common.column.encoding",
				StringCast.encoding);
	}

	static Date asDate(final StringColumn column) throws ParseException {
		String value = column.asString();
		if (null == value) {
			return null;
		}

		// FastDateFormat 可以只解析前缀。优先完整匹配，避免丢失扩展格式中的毫秒或时区。
		Date prefix = null;
		for (int i = 0; i < defaultFormatters.length + extraFormats.size(); i++) {
			FastDateFormat formatter;
			if (i < defaultFormatters.length) {
				formatter = defaultFormatters[i];
			} else {
				try {
					formatter = FastDateFormat.getInstance(extraFormats.get(i - defaultFormatters.length), timeZoner);
				} catch (IllegalArgumentException e) {
					// 已有可用结果时，不让原本不会访问的非法格式影响转换。
					if (prefix != null) {
						return prefix;
					}
					throw e;
				}
			}
			ParsePosition position = new ParsePosition(0);
			Date parsed = formatter.parse(value, position);
			if (parsed != null && position.getIndex() == value.length()) {
				return parsed;
			}
			if (prefix == null) {
				prefix = parsed;
			}
		}
		if (prefix != null) {
			return prefix;
		}
		throw new ParseException("Unable to parse the date: " + value, 0);
	}
	
	static Date asDate(final StringColumn column, String dateFormat) throws ParseException {
		ParseException e;
		try {
			return FastDateFormat.getInstance(dateFormat, StringCast.timeZoner).parse(column.asString());
		} catch (ParseException ignored) {
			e = ignored;
		}
		throw e;
	}

	static byte[] asBytes(final StringColumn column)
			throws UnsupportedEncodingException {
		if (null == column.asString()) {
			return null;
		}

		return column.asString().getBytes(StringCast.encoding);
	}
}

/**
 * 后续为了可维护性，可以考虑直接使用 apache 的DateFormatUtils.
 * 
 * 迟南已经修复了该问题，但是为了维护性，还是直接使用apache的内置函数
 */
class DateCast {

	static String datetimeFormat = "yyyy-MM-dd HH:mm:ss";

	static String dateFormat = "yyyy-MM-dd";

	static String timeFormat = "HH:mm:ss";

	static String timeZone = "GMT+8";

	static TimeZone timeZoner = TimeZone.getTimeZone(DateCast.timeZone);

	static void init(final Configuration configuration) {
		DateCast.datetimeFormat = configuration.getString(
				"common.column.datetimeFormat", datetimeFormat);
		DateCast.timeFormat = configuration.getString(
				"common.column.timeFormat", timeFormat);
		DateCast.dateFormat = configuration.getString(
				"common.column.dateFormat", dateFormat);
		DateCast.timeZone = configuration.getString("common.column.timeZone",
				DateCast.timeZone);
		DateCast.timeZoner = TimeZone.getTimeZone(DateCast.timeZone);
		return;
	}

	static String asString(final DateColumn column) {
		if (null == column.asDate()) {
			return null;
		}

		switch (column.getSubType()) {
		case DATE:
			return DateFormatUtils.format(column.asDate(), DateCast.dateFormat,
					DateCast.timeZoner);
		case TIME:
			return DateFormatUtils.format(column.asDate(), DateCast.timeFormat,
					DateCast.timeZoner);
		case DATETIME:
			return DateFormatUtils.format(column.asDate(),
					DateCast.datetimeFormat, DateCast.timeZoner);
		default:
			throw DataXException
					.asDataXException(CommonErrorCode.CONVERT_NOT_SUPPORT,
							"时间类型出现不支持类型，目前仅支持DATE/TIME/DATETIME。该类型属于编程错误，请反馈给DataX开发团队 .");
		}
	}
}

class BytesCast {
	static String encoding = "utf-8";

	static void init(final Configuration configuration) {
		BytesCast.encoding = configuration.getString("common.column.encoding",
				BytesCast.encoding);
		return;
	}

	static String asString(final BytesColumn column)
			throws UnsupportedEncodingException {
		if (null == column.asBytes()) {
			return null;
		}

		return new String(column.asBytes(), encoding);
	}
}