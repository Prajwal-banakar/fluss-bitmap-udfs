package org.apache.fluss.udfs;

import org.apache.flink.table.functions.ScalarFunction;
import org.roaringbitmap.RoaringBitmap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;

public class RBBuild extends ScalarFunction {
    public byte[] eval(int[] integers) {
        if (integers == null) {
            return null;
        }
        try {
            RoaringBitmap bitmap = RoaringBitmap.bitmapOf(integers);
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(baos);
            bitmap.serialize(dos);
            return baos.toByteArray();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}