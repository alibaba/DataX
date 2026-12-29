package com.starrocks.connector.datax.plugin.writer.starrockswriter.manager;

import com.starrocks.connector.datax.plugin.writer.starrockswriter.StarRocksWriterOptions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StarRocksBatchEntityTest {

    @Test
    void streamsCsvRowsWithExactLengthAndRepeatableReplay() throws Exception {
        byte[] delimiter = "\u0002".getBytes(StandardCharsets.UTF_8);
        List<byte[]> rows = Arrays.asList(
                "1\u0001alice".getBytes(StandardCharsets.UTF_8),
                "2\u0001bob".getBytes(StandardCharsets.UTF_8));
        StarRocksBatchEntity entity = new StarRocksBatchEntity(
                rows, StarRocksWriterOptions.StreamLoadFormat.CSV, delimiter);

        byte[] expected = "1\u0001alice\u00022\u0001bob\u0002".getBytes(StandardCharsets.UTF_8);
        assertEquals(expected.length, entity.getContentLength());
        assertTrue(entity.isRepeatable());
        assertFalse(entity.isStreaming());

        AtomicBoolean closed = new AtomicBoolean(false);
        ByteArrayOutputStream first = new ByteArrayOutputStream() {
            @Override
            public void close() {
                closed.set(true);
            }
        };
        entity.writeTo(first);
        assertFalse(closed.get(), "writeTo must not close underlying OutputStream");
        assertArrayEquals(expected, first.toByteArray());

        ByteArrayOutputStream second = new ByteArrayOutputStream();
        entity.writeTo(second);
        assertArrayEquals(expected, second.toByteArray());
    }

    @Test
    void streamsJsonArrayForEmptySingleAndMultipleRows() throws Exception {
        byte[] unusedDelimiter = "\n".getBytes(StandardCharsets.UTF_8);

        StarRocksBatchEntity empty = new StarRocksBatchEntity(
                Collections.emptyList(), StarRocksWriterOptions.StreamLoadFormat.JSON, unusedDelimiter);
        assertEquals(2L, empty.getContentLength());
        ByteArrayOutputStream emptyOut = new ByteArrayOutputStream();
        empty.writeTo(emptyOut);
        assertEquals("[]", emptyOut.toString("UTF-8"));

        StarRocksBatchEntity single = new StarRocksBatchEntity(
                Collections.singletonList("{\"id\":1}".getBytes(StandardCharsets.UTF_8)),
                StarRocksWriterOptions.StreamLoadFormat.JSON, unusedDelimiter);
        assertEquals(10L, single.getContentLength());
        ByteArrayOutputStream singleOut = new ByteArrayOutputStream();
        single.writeTo(singleOut);
        assertEquals("[{\"id\":1}]", singleOut.toString("UTF-8"));

        StarRocksBatchEntity multi = new StarRocksBatchEntity(
                Arrays.asList(
                        "{\"id\":1}".getBytes(StandardCharsets.UTF_8),
                        "{\"id\":2}".getBytes(StandardCharsets.UTF_8)),
                StarRocksWriterOptions.StreamLoadFormat.JSON, unusedDelimiter);
        String expected = "[{\"id\":1},{\"id\":2}]";
        assertEquals(expected.getBytes(StandardCharsets.UTF_8).length, multi.getContentLength());
        ByteArrayOutputStream multiOut = new ByteArrayOutputStream();
        multi.writeTo(multiOut);
        assertEquals(expected, multiOut.toString("UTF-8"));
    }
}
