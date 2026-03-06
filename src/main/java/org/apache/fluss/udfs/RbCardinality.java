package org.apache.fluss.udfs;

import org.apache.flink.table.functions.ScalarFunction;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;

/**
 * RB_CARDINALITY(bitmap BYTES) -> BIGINT
 *
 * Reads a serialized Roaring64Bitmap (stored as BYTES in Fluss) and returns
 * the number of unique elements in it — i.e., the unique visitor count.
 *
 * This is used in the SELECT query to turn the raw bitmap bytes stored
 * by Fluss into a human-readable integer count.
 *
 * Usage in Flink SQL (after registering the JAR):
 *   CREATE TEMPORARY FUNCTION RB_CARDINALITY
 *       AS 'org.apache.fluss.udfs.RbCardinality';
 *
 *   SELECT
 *       profile_id,
 *       total_clicks,
 *       RB_CARDINALITY(unique_visitors) AS unique_visitor_count
 *   FROM user_profiles;
 */
public class RbCardinality extends ScalarFunction {

    /**
     * Called by Flink for each row. Returns the number of unique integers
     * stored in the bitmap.
     *
     * @param bitmapBytes  the serialized Roaring64Bitmap byte array from Fluss
     * @return             count of unique user IDs in the bitmap, or null if input is null
     */
    public Long eval(byte[] bitmapBytes) {
        if (bitmapBytes == null || bitmapBytes.length == 0) {
            return 0L;
        }

        try {
            // Deserialize the byte array back into a Roaring64Bitmap
            Roaring64Bitmap bitmap = new Roaring64Bitmap();
            ByteArrayInputStream bis = new ByteArrayInputStream(bitmapBytes);
            DataInputStream dis = new DataInputStream(bis);
            bitmap.deserialize(dis);

            // getLongCardinality() returns the count of unique elements
            return bitmap.getLongCardinality();
        } catch (IOException e) {
            throw new RuntimeException("Failed to deserialize RoaringBitmap bytes", e);
        }
    }
}