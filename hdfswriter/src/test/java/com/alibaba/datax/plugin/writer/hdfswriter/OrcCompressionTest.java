package com.alibaba.datax.plugin.writer.hdfswriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.util.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapred.JobConf;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcConf;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

public class OrcCompressionTest {
    @TempDir
    File folder;

    @Test
    public void writesUncompressedOrcWhenCompressionIsDisabled() throws IOException {
        assertCompression("NONE", CompressionKind.NONE);
    }

    @Test
    public void defaultsToUncompressedOrc() throws IOException {
        assertCompression(null, CompressionKind.NONE);
    }

    @Test
    public void writesSnappyOrcWhenRequested() throws IOException {
        assertCompression("snappy", CompressionKind.SNAPPY);
    }

    @Test
    public void usesExistingOrcConfigurationWhenCompressionIsOmitted() throws IOException {
        assertCompression(null, OrcConf.COMPRESS.getAttribute(), "SNAPPY", CompressionKind.SNAPPY);
    }

    @Test
    public void usesLegacyHiveConfigurationWhenCompressionIsOmitted() throws IOException {
        assertCompression(null, OrcConf.COMPRESS.getHiveConfName(), "SNAPPY", CompressionKind.SNAPPY);
    }

    @Test
    public void explicitCompressionOverridesTheExistingOrcConfiguration() throws IOException {
        assertCompression("NONE", OrcConf.COMPRESS.getAttribute(), "SNAPPY", CompressionKind.NONE);
    }

    @Test
    public void jobInitializationLeavesOmittedCompressionUnset() {
        Configuration config = Configuration.from(
                "{\"defaultFS\":\"file:///\",\"fileType\":\"orc\",\"fileName\":\"output\","
                        + "\"writeMode\":\"append\",\"fieldDelimiter\":\",\","
                        + "\"column\":[{\"name\":\"value\",\"type\":\"STRING\"}],"
                        + "\"hadoopConfig\":{\"fs.file.impl.disable.cache\":true,\"orc.compress\":\"SNAPPY\"}}");
        config.set(Key.PATH, folder.toURI().getPath());
        HdfsWriter.Job job = new HdfsWriter.Job();
        job.setPluginJobConf(config);
        job.init();
        try {
            assertNull(job.getPluginJobConf().getString(Key.COMPRESS));
        } finally {
            job.destroy();
        }
    }

    private void assertCompression(String configuredCompression, CompressionKind expected) throws IOException {
        assertCompression(configuredCompression, null, null, expected);
    }

    private void assertCompression(String configuredCompression, String hadoopKey, String hadoopCompression,
                                   CompressionKind expected) throws IOException {
        Configuration config = Configuration.from("{\"column\":[{\"name\":\"value\",\"type\":\"STRING\"}]}");
        if (configuredCompression != null) {
            config.set(Key.COMPRESS, configuredCompression);
        }
        HdfsHelper helper = new HdfsHelper();
        helper.conf = new JobConf();
        if (hadoopKey != null) {
            helper.conf.set(hadoopKey, hadoopCompression);
        }
        Path file = new Path(new File(folder, "output.orc").toURI());
        try (FileSystem local = FileSystem.newInstanceLocal(helper.conf)) {
            helper.fileSystem = local;
            helper.orcFileStartWrite(new RecordReceiver() {
                private Record next = new SingleColumnRecord();

                @Override
                public Record getFromReader() {
                    Record record = next;
                    next = null;
                    return record;
                }

                @Override
                public void shutdown() {
                }
            }, config, file.toString(), null);
            try (Reader reader = OrcFile.createReader(file, OrcFile.readerOptions(helper.conf).filesystem(local))) {
                assertEquals(1, reader.getNumberOfRows());
                assertEquals(expected, reader.getCompressionKind());
            }
        }
    }

    private static final class SingleColumnRecord implements Record {
        private final Column value = new StringColumn("sample");

        @Override
        public Column getColumn(int index) {
            return value;
        }

        @Override
        public int getColumnNumber() {
            return 1;
        }

        @Override
        public void addColumn(Column column) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setColumn(int index, Column column) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getByteSize() {
            return value.getByteSize();
        }

        @Override
        public int getMemorySize() {
            return value.getByteSize();
        }

        @Override
        public void setMeta(Map<String, String> meta) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, String> getMeta() {
            return null;
        }
    }
}
