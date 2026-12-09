package com.alibaba.datax.plugin.unstructuredstorage.reader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 单测用的记录捕获工具：把发送出去的记录按列字符串值收集起来，便于断言切分结果。
 */
final class RecordCapture {

	private RecordCapture() {
	}

	static class Sender implements RecordSender {
		final List<List<String>> records = new ArrayList<List<String>>();

		@Override
		public Record createRecord() {
			return new CapRecord();
		}

		@Override
		public void sendToWriter(Record record) {
			List<String> row = new ArrayList<String>();
			for (int i = 0; i < record.getColumnNumber(); i++) {
				row.add(record.getColumn(i).asString());
			}
			this.records.add(row);
		}

		@Override
		public void flush() {
		}

		@Override
		public void terminate() {
		}

		@Override
		public void shutdown() {
		}
	}

	static class Collector extends TaskPluginCollector {
		final List<String> dirtyMessages = new ArrayList<String>();

		@Override
		public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
			this.dirtyMessages.add(errorMessage);
		}

		@Override
		public void collectMessage(String key, String value) {
		}
	}

	static class CapRecord implements Record {
		private final List<Column> columns = new ArrayList<Column>();
		private Map<String, String> meta = new HashMap<String, String>();

		@Override
		public void addColumn(Column column) {
			this.columns.add(column);
		}

		@Override
		public void setColumn(int i, Column column) {
			this.columns.set(i, column);
		}

		@Override
		public Column getColumn(int i) {
			return this.columns.get(i);
		}

		@Override
		public int getColumnNumber() {
			return this.columns.size();
		}

		@Override
		public int getByteSize() {
			return 0;
		}

		@Override
		public int getMemorySize() {
			return 0;
		}

		@Override
		public void setMeta(Map<String, String> meta) {
			this.meta = meta;
		}

		@Override
		public Map<String, String> getMeta() {
			return this.meta;
		}

		@Override
		public String toString() {
			return this.columns.toString();
		}
	}
}
