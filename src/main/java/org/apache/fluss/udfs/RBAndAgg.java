package org.apache.fluss.udfs;

import org.apache.flink.table.functions.AggregateFunction;
import org.roaringbitmap.RoaringBitmap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

public class RBAndAgg extends AggregateFunction<byte[], RoaringBitmap> {

    @Override
    public RoaringBitmap createAccumulator() {
        return new RoaringBitmap();
    }

    @Override
    public byte[] getValue(RoaringBitmap accumulator) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(baos);
            accumulator.serialize(dos);
            return baos.toByteArray();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public void accumulate(RoaringBitmap accumulator, byte[] bitmapBytes) {
        if (bitmapBytes != null) {
            try {
                RoaringBitmap other = new RoaringBitmap();
                other.deserialize(ByteBuffer.wrap(bitmapBytes));
                accumulator.and(other);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    public void merge(RoaringBitmap accumulator, Iterable<RoaringBitmap> it) {
        for (RoaringBitmap other : it) {
            accumulator.and(other);
        }
    }
}
