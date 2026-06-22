package org.apache.fluss.udfs;

import org.apache.flink.table.functions.AggregateFunction;
import org.roaringbitmap.RoaringBitmap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;

public class RBBuildAgg extends AggregateFunction<byte[], RoaringBitmap> {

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

    public void accumulate(RoaringBitmap accumulator, Integer value) {
        if (value != null) {
            accumulator.add(value);
        }
    }

    public void merge(RoaringBitmap accumulator, Iterable<RoaringBitmap> it) {
        for (RoaringBitmap other : it) {
            accumulator.or(other);
        }
    }
}
