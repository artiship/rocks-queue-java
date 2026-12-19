package com.me.rocks.queue.util;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

public class Bytes {
    /**
     * Transforms a long value to the platform-specific
     * byte representation.
     *
     * @param value numeric value.
     * @return platform-specific long value.
     */
    public static byte[] longToByte(long value) {
        ByteBuffer longBuffer = ByteBuffer.allocate(8);
        longBuffer.putLong(0, value);
        return longBuffer.array();
    }

    /**
     * Transforms platform specific byte representation
     * to long value.
     *
     * @param data platform-specific byte array.
     *
     * @return numeric value.
     */
    public static long byteToLong(byte[] data) {
        if (data != null) {
            ByteBuffer longBuffer = ByteBuffer.allocate(8);
            longBuffer.put(data, 0, 8);
            longBuffer.flip();
            return longBuffer.getLong();
        }
        return 0;
    }

    /**
     * Encodes a long as 8 little-endian bytes. RocksDB's uint64add merge
     * operator interprets both existing values and operands as little-endian.
     */
    public static byte[] longToByteLE(long value) {
        return ByteBuffer.allocate(Long.BYTES)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putLong(value)
                .array();
    }

    public static long byteToLongLE(byte[] data) {
        if (data != null) {
            return ByteBuffer.wrap(data, 0, Long.BYTES)
                    .order(ByteOrder.LITTLE_ENDIAN)
                    .getLong();
        }
        return 0;
    }

    public static byte[] stringToBytes(String key) {
        if(key == null) {
            return null;
        }
        return key.getBytes(StandardCharsets.UTF_8);
    }

    public static String bytesToString(byte[] bytes) {
        if(bytes == null) {
            return null;
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /**
     * Utility constructor
     */
    private Bytes() {
    }
}
