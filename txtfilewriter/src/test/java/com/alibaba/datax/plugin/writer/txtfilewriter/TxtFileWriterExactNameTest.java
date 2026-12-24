package com.alibaba.datax.plugin.writer.txtfilewriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;

class TxtFileWriterExactNameTest {
    @TempDir Path dir;

    private Configuration config(String name, String mode) {
        Configuration c = Configuration.newDefault();
        c.set("path", dir.toString());
        c.set("fileName", name);
        c.set("writeMode", mode);
        c.set("fileFormat", "csv");
        c.set("exactFileName", true);
        return c;
    }

    private TxtFileWriter.Job job(Configuration c) {
        TxtFileWriter.Job job = new TxtFileWriter.Job();
        job.setPluginJobConf(c);
        job.init();
        return job;
    }

    private void write(Configuration c) {
        TxtFileWriter.Task task = new TxtFileWriter.Task();
        task.setPluginJobConf(c);
        task.setTaskPluginCollector(TestCollectors.noDirty());
        task.init();
        task.prepare();
        task.startWrite(TestRecords.receiver(TestRecords.row("a", "b")));
        task.post();
        task.destroy();
    }

    @ParameterizedTest
    @CsvSource({"output,csv", "output.data,csv", "export,text"})
    void writesLiteralsRegardlessOfFormat(String name, String format) throws Exception {
        Files.write(dir.resolve(name + ".old"), new byte[]{1});
        Configuration c = config(name, "nonConflict");
        c.set("fileFormat", format);
        c.set("fieldDelimiter", ",");
        TxtFileWriter.Job job = job(c);
        job.prepare();
        Configuration task = job.split(1).get(0);
        assertEquals(name, task.getString("fileName"));
        write(task);
        assertEquals(Collections.singletonList("a,b"), Files.readAllLines(dir.resolve(name), StandardCharsets.UTF_8));
        assertArrayEquals(new byte[]{1}, Files.readAllBytes(dir.resolve(name + ".old")));
    }

    @Test void rejectsMultipleWriterTasksWithoutCreatingOutput() {
        TxtFileWriter.Job job = job(config("output.csv", "nonConflict"));
        job.prepare();
        assertThrows(DataXException.class, () -> job.split(2));
        assertFalse(Files.exists(dir.resolve("output.csv")));
    }

    @Test void existingTargetFailsEarlyAndIsNeverOpenedForWriting() throws Exception {
        Path target = dir.resolve("output.csv");
        Files.write(target, new byte[]{42});
        TxtFileWriter.Job job = job(config("output.csv", "nonConflict"));
        assertThrows(DataXException.class, job::prepare);
        assertArrayEquals(new byte[]{42}, Files.readAllBytes(target));
    }

    @Test void targetCreatedAfterSplitIsNotOverwritten() throws Exception {
        TxtFileWriter.Job job = job(config("output.csv", "nonConflict"));
        job.prepare();
        Configuration task = job.split(1).get(0);
        Path target = dir.resolve("output.csv");
        Files.write(target, new byte[]{42});
        assertThrows(DataXException.class, () -> write(task));
        assertArrayEquals(new byte[]{42}, Files.readAllBytes(target));
    }

    @ParameterizedTest @ValueSource(strings = {"append", "truncate"})
    void rejectsOtherModesBeforeAnyFileOperation(String mode) throws Exception {
        Path keep = dir.resolve("output.csv");
        Files.write(keep, new byte[]{42});
        assertThrows(DataXException.class, () -> job(config("output.csv", mode)));
        assertArrayEquals(new byte[]{42}, Files.readAllBytes(keep));
    }

    @Test void missingDirectoryIsNotCreated() {
        Configuration c = config("output", "nonConflict");
        Path missing = dir.resolve("not-created");
        c.set("path", missing.toString());
        assertThrows(DataXException.class, () -> job(c));
        assertFalse(Files.exists(missing));
    }

    @ParameterizedTest @ValueSource(strings = {"sub/output", "sub\\output", ".", ".."})
    void exactNameMustBeOneFileName(String name) {
        assertThrows(DataXException.class, () -> job(config(name, "nonConflict")));
    }
}
