package org.apache.fluss.udfs;

import org.apache.flink.table.functions.ScalarFunction;
import org.roaringbitmap.RoaringBitmap;

import java.io.IOException;
import java.nio.ByteBuffer;

public class RBToArray extends ScalarFunction {
    public int[] eval(byte[] bitmapBytes) {
        if (bitmapBytes == null) {
            return null;
        }
        try {
            RoaringBitmap bitmap = new RoaringBitmap();
            bitmap.deserialize(ByteBuffer.wrap(bitmapBytes));
            return bitmap.toArray();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}