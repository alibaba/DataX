package com.alibaba.datax.plugin.rdbms.util;

import com.google.common.io.LittleEndianDataInputStream;
import com.google.common.io.LittleEndianDataOutputStream;
import com.google.common.primitives.Ints;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;

import static org.junit.Assert.assertEquals;

/**
 * 覆盖 #1812：guava r05 没有 Ints.fromBytes(BBBB)I，clickhouse-jdbc 读 LZ4 压缩块时
 * LittleEndianDataInputStream.readInt 会调到它，运行期抛 NoSuchMethodError。
 * 这里直接锁住该 API 的存在与语义，并复现 readInt 的调用链；
 * 若 guava 被降回 r05，本类引用的 API 不存在，测试编译即失败；
 * 运行期若旧 jar 抢先加载，则表现为 NoSuchMethodError。
 */
public class GuavaIntsFromBytesTest {

    @Test
    public void intsFromBytesExistsAndCombinesBigEndian() {
        assertEquals(0x01020304,
                Ints.fromBytes((byte) 0x01, (byte) 0x02, (byte) 0x03, (byte) 0x04));
    }

    @Test
    public void intsFromBytesSignExtendsHighByte() {
        assertEquals(-1,
                Ints.fromBytes((byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF));
        assertEquals(0xFF000000,
                Ints.fromBytes((byte) 0xFF, (byte) 0x00, (byte) 0x00, (byte) 0x00));
    }

    /**
     * 复现 ClickHouseLZ4Stream.readNextBlock 的调用链：readInt -> Ints.fromBytes。
     * 小端写入、小端读回，验证整条链路在当前 guava 版本上可用。
     */
    @Test
    public void littleEndianReadIntRoundTrip() throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        LittleEndianDataOutputStream out = new LittleEndianDataOutputStream(buffer);
        out.writeInt(0x12345678);
        out.writeInt(-1);
        out.close();

        LittleEndianDataInputStream in = new LittleEndianDataInputStream(
                new ByteArrayInputStream(buffer.toByteArray()));
        assertEquals(0x12345678, in.readInt());
        assertEquals(-1, in.readInt());
        in.close();
    }
}