/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.io.stream;

import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.test.ESTestCase;

import static org.elasticsearch.common.io.stream.StreamOutputHelper.MAX_CHAR_BYTES;
import static org.elasticsearch.common.io.stream.StreamOutputHelper.utf8FitsIn;

public class StreamOutputHelperTests extends ESTestCase {

    private static final int MAX_SMALL_CHAR_COUNT = 1000;
    private static final int MAX_EXTRA_BYTES = 6;
    private static final int MAX_SMALL_AVAILABLE = 4000;

    /**
     * Char counts whose worst-case UTF-8 size, {@code charCount * MAX_CHAR_BYTES}, plus a few prefix bytes exceeds
     * {@link Integer#MAX_VALUE}.
     */
    private static final int[] HUGE_CHAR_COUNTS = { 715_827_881, 715_827_882, 1_000_000_000, 1_431_655_765, Integer.MAX_VALUE };

    /** Prefix sizes used by the fast paths: a vInt length, optionally preceded by a marker byte. */
    private static final int[] HUGE_EXTRA_BYTES = { 5, 6 };

    public void testUtf8FitsInSmallValues() {
        for (int iteration = 0; iteration < 100; iteration++) {
            final int charCount = randomIntBetween(0, MAX_SMALL_CHAR_COUNT);
            final int extraBytes = randomIntBetween(0, MAX_EXTRA_BYTES);
            final int available = randomIntBetween(0, MAX_SMALL_AVAILABLE);
            final long worstCase = (long) charCount * MAX_CHAR_BYTES + extraBytes;
            assertEquals(worstCase <= available, utf8FitsIn(charCount, extraBytes, available));
        }
    }

    public void testUtf8FitsInBoundary() {
        final int charCount = randomIntBetween(0, MAX_SMALL_CHAR_COUNT);
        final int extraBytes = randomIntBetween(0, MAX_EXTRA_BYTES);
        final int exactFit = charCount * MAX_CHAR_BYTES + extraBytes;
        assertTrue(utf8FitsIn(charCount, extraBytes, exactFit));
        assertTrue(utf8FitsIn(charCount, extraBytes, exactFit + 1));
        if (exactFit > 0) {
            assertFalse(utf8FitsIn(charCount, extraBytes, exactFit - 1));
        }
        assertTrue(utf8FitsIn(0, 0, 0));
        assertFalse(utf8FitsIn(1, 0, MAX_CHAR_BYTES - 1));
    }

    public void testUtf8FitsInDoesNotOverflow() {
        for (int charCount : HUGE_CHAR_COUNTS) {
            for (int extraBytes : HUGE_EXTRA_BYTES) {
                assertFalse(
                    "charCount=" + charCount + ", extraBytes=" + extraBytes + ", available=Integer.MAX_VALUE",
                    utf8FitsIn(charCount, extraBytes, Integer.MAX_VALUE)
                );
                assertFalse(
                    "charCount=" + charCount + ", extraBytes=" + extraBytes + ", available=" + PageCacheRecycler.BYTE_PAGE_SIZE,
                    utf8FitsIn(charCount, extraBytes, PageCacheRecycler.BYTE_PAGE_SIZE)
                );
            }
        }
    }

    public void testUtf8FitsInLargestFittingCharCount() {
        final int extraBytes = randomIntBetween(0, MAX_EXTRA_BYTES);
        final int largestFitting = (Integer.MAX_VALUE - extraBytes) / MAX_CHAR_BYTES;
        assertTrue(utf8FitsIn(largestFitting, extraBytes, Integer.MAX_VALUE));
        assertFalse(utf8FitsIn(largestFitting + 1, extraBytes, Integer.MAX_VALUE));
    }
}
