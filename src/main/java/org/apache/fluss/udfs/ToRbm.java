package org.apache.fluss.udfs;

import org.apache.flink.table.functions.ScalarFunction;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/**
 * TO_RBM(uid INT) -> BYTES
 *
 * Converts a single integer user ID into a serialized RoaringBitmap byte array.
 *
 * This is used in the INSERT pipeline so that each individual uid becomes a
 * one-element bitmap. Fluss's rbm64 Aggregation Merge Engine then OR-s all
 * the incoming bitmaps together at the storage layer, keeping a running count
 * of unique visitors per profile group.
 *
 * Usage in Flink SQL (after registering the JAR):
 *   CREATE TEMPORARY FUNCTION TO_RBM AS 'org.apache.fluss.udfs.ToRbm';
 *
 *   INSERT INTO user_profiles
 *   SELECT d.uid, TO_RBM(d.uid), CAST(e.click_count AS BIGINT) FROM ...
 */
public class ToRbm extends ScalarFunction {

    /**
     * Called by Flink for each row. Flink infers the return type (BYTES)
     * from the Java return type byte[].
     *
     * @param uid  the integer user ID to encode into a bitmap
     * @return     serialized Roaring64Bitmap as a byte array, or null if uid is null
     */
    public byte[] eval(Integer uid) {
        if (uid == null) {
            return null;
        }

        // Create a new 64-bit RoaringBitmap and add this single uid.
        // We use Roaring64Bitmap (64-bit) to match Fluss's rbm64 format.
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        bitmap.addLong(uid.longValue());

        // Compact the internal structure before serializing (saves space)
        bitmap.runOptimize();

        // Serialize the bitmap to a raw byte array
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(bos);
            bitmap.serialize(dos);
            dos.flush();
            return bos.toByteArray();
        } catch (IOException e) {
            throw new RuntimeException("Failed to serialize RoaringBitmap for uid=" + uid, e);
        }
    }
}