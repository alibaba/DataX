package com.alibaba.datax.plugin.reader.hdfsreader;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

class HdfsReaderEmptyInputTest {
    @TempDir
    File directory;

    private Configuration config() {
        Configuration config = Configuration.from("{\"defaultFS\":\"file:///\",\"fileType\":\"text\","
                + "\"column\":[{\"index\":0,\"type\":\"string\"}]}");
        config.set(Key.PATH, directory.getAbsolutePath());
        return config;
    }

    private List<Configuration> split(Configuration config) {
        HdfsReader.Job job = new HdfsReader.Job();
        job.setPluginJobConf(config);
        job.init();
        job.prepare();
        return job.split(4);
    }

    @Test
    void emptyDirectoryStillFailsByDefaultAndWhenDisabled() {
        Configuration config = config();
        assertEquals(HdfsReaderErrorCode.EMPTY_DIR_EXCEPTION,
                assertThrows(DataXException.class, () -> split(config)).getErrorCode());
        config.set(Key.SUCCESS_ON_NO_FILE, false);
        assertEquals(HdfsReaderErrorCode.EMPTY_DIR_EXCEPTION,
                assertThrows(DataXException.class, () -> split(config)).getErrorCode());
    }

    @Test
    void emptyDirectoryProducesOneRunnableSliceWithNoRecords() {
        Configuration config = config();
        config.set(Key.SUCCESS_ON_NO_FILE, true);
        List<Configuration> slices = split(config);
        assertEquals(1, slices.size());
        Configuration slice = Configuration.from(slices.get(0).toJSON());
        assertTrue(slice.getList(Constant.SOURCE_FILES, String.class).isEmpty());

        HdfsReader.Task task = new HdfsReader.Task();
        task.setPluginJobConf(slice);
        task.init();
        RecordSender sender = mock(RecordSender.class);
        task.startRead(sender);
        verifyNoInteractions(sender);
    }

    @Test
    void emptyAndHiddenFilesDoNotMaskRealData() throws Exception {
        Configuration config = config();
        config.set(Key.SUCCESS_ON_NO_FILE, true);
        Files.createFile(new File(directory, "part-0").toPath());
        Files.write(new File(directory, "_SUCCESS").toPath(), new byte[]{1});
        assertTrue(split(config).get(0).getList(Constant.SOURCE_FILES, String.class).isEmpty());

        Files.write(new File(directory, "part-1").toPath(), "record\n".getBytes(StandardCharsets.UTF_8));
        List<Configuration> slices = split(config);
        assertEquals(1, slices.size());
        List<String> files = slices.get(0).getList(Constant.SOURCE_FILES, String.class);
        assertEquals(1, files.size());
        assertTrue(files.get(0).endsWith("/part-1"));
    }

    @Test
    void missingPathStillFailsWhenEnabled() {
        Configuration config = config();
        config.set(Key.SUCCESS_ON_NO_FILE, true);
        config.set(Key.PATH, new File(directory, "missing").getAbsolutePath());
        assertEquals(HdfsReaderErrorCode.PATH_CONFIG_ERROR,
                assertThrows(DataXException.class, () -> split(config)).getErrorCode());
    }

    @Test
    void wrongFileTypeStillFailsWhenEnabled() throws Exception {
        Configuration config = config();
        config.set(Key.SUCCESS_ON_NO_FILE, true);
        config.set(Key.FILETYPE, "orc");
        Files.write(new File(directory, "part-1").toPath(), "plain text\n".getBytes(StandardCharsets.UTF_8));
        assertEquals(HdfsReaderErrorCode.FILE_TYPE_UNSUPPORT,
                assertThrows(DataXException.class, () -> split(config)).getErrorCode());
    }
}
