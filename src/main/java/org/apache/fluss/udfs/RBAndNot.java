package org.apache.fluss.udfs;

import org.apache.flink.table.functions.ScalarFunction;
import org.roaringbitmap.RoaringBitmap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

public class RBAndNot extends ScalarFunction {
    public byte[] eval(byte[] bitmapBytes1, byte[] bitmapBytes2) {
        if (bitmapBytes1 == null || bitmapBytes2 == null) {
            return null;
        }
        try {
            RoaringBitmap bitmap1 = new RoaringBitmap();
            bitmap1.deserialize(ByteBuffer.wrap(bitmapBytes1));

            RoaringBitmap bitmap2 = new RoaringBitmap();
            bitmap2.deserialize(ByteBuffer.wrap(bitmapBytes2));

            bitmap1.andNot(bitmap2);

            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(baos);
            bitmap1.serialize(dos);
            return baos.toByteArray();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}