package com.starrocks.connector.datax.plugin.writer.starrockswriter.manager;

import com.starrocks.connector.datax.plugin.writer.starrockswriter.StarRocksWriterOptions;
import org.apache.http.entity.AbstractHttpEntity;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Repeatable streaming HTTP entity for StarRocks Stream Load batches.
 * Streams rows directly to the socket output stream instead of materializing
 * a single contiguous byte[] copy of the entire batch (avoiding G1 Humongous allocations).
 */
class StarRocksBatchEntity extends AbstractHttpEntity {

    private static final int BUFFER_SIZE = 64 * 1024;
    private static final byte[] JSON_OPEN = "[".getBytes(StandardCharsets.UTF_8);
    private static final byte[] JSON_COMMA = ",".getBytes(StandardCharsets.UTF_8);
    private static final byte[] JSON_CLOSE = "]".getBytes(StandardCharsets.UTF_8);

    private final List<byte[]> rows;
    private final StarRocksWriterOptions.StreamLoadFormat format;
    private final byte[] lineDelimiter;
    private final long contentLength;

    StarRocksBatchEntity(List<byte[]> rows, StarRocksWriterOptions.StreamLoadFormat format, byte[] lineDelimiter) {
        this.rows = rows;
        this.format = format;
        this.lineDelimiter = lineDelimiter;
        this.contentLength = computeContentLength(rows, format, lineDelimiter);
    }

    static long computeContentLength(List<byte[]> rows,
                                     StarRocksWriterOptions.StreamLoadFormat format,
                                     byte[] lineDelimiter) {
        long rowBytes = 0L;
        for (byte[] row : rows) {
            rowBytes += row.length;
        }
        if (StarRocksWriterOptions.StreamLoadFormat.CSV.equals(format)) {
            return rowBytes + (long) rows.size() * lineDelimiter.length;
        }
        if (StarRocksWriterOptions.StreamLoadFormat.JSON.equals(format)) {
            return rowBytes + (rows.isEmpty() ? 2L : (long) rows.size() + 1L);
        }
        throw new IllegalArgumentException("Unsupported StarRocks Stream Load format: " + format);
    }

    @Override
    public boolean isRepeatable() {
        return true;
    }

    @Override
    public long getContentLength() {
        return contentLength;
    }

    @Override
    public InputStream getContent() {
        throw new UnsupportedOperationException("StarRocksBatchEntity only supports writeTo(OutputStream)");
    }

    @Override
    public void writeTo(OutputStream outStream) throws IOException {
        if (outStream == null) {
            throw new IllegalArgumentException("Output stream may not be null");
        }
        BufferedOutputStream bos = new BufferedOutputStream(outStream, BUFFER_SIZE);
        if (StarRocksWriterOptions.StreamLoadFormat.CSV.equals(format)) {
            for (byte[] row : rows) {
                bos.write(row);
                bos.write(lineDelimiter);
            }
        } else if (StarRocksWriterOptions.StreamLoadFormat.JSON.equals(format)) {
            bos.write(JSON_OPEN);
            boolean first = true;
            for (byte[] row : rows) {
                if (!first) {
                    bos.write(JSON_COMMA);
                }
                bos.write(row);
                first = false;
            }
            bos.write(JSON_CLOSE);
        } else {
            throw new IOException("Unsupported StarRocks Stream Load format: " + format);
        }
        // Flush buffered bytes without closing the underlying HTTP socket stream.
        bos.flush();
    }

    @Override
    public boolean isStreaming() {
        return false;
    }
}
