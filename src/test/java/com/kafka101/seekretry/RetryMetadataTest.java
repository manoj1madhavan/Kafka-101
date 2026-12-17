package com.kafka101.seekretry;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class RetryMetadataTest {

    @Test
    void roundTrips() {
        RetryMetadata m = new RetryMetadata(42, 3, 1_734_000_000_000L);
        assertEquals(m, RetryMetadata.decode(42, m.encode()));
    }

    @Test
    void ignoresMarkerForDifferentOffset() {
        // e.g. someone reset the group's offsets by hand: the old marker no longer applies
        String meta = new RetryMetadata(42, 3, 0).encode();
        assertNull(RetryMetadata.decode(43, meta));
    }

    @Test
    void ignoresEmptyOrForeignMetadata() {
        assertNull(RetryMetadata.decode(0, null));
        assertNull(RetryMetadata.decode(0, ""));
        assertNull(RetryMetadata.decode(0, "something-else"));
    }

    @Test
    void ignoresMalformedMarker() {
        assertNull(RetryMetadata.decode(42, "retry;offset=42;attempts=abc"));
        assertNull(RetryMetadata.decode(42, "retry;offset=42"));
    }

    @Test
    void toleratesUnknownFields() {
        RetryMetadata m = RetryMetadata.decode(7, "retry;offset=7;attempts=2;retryAt=5;owner=c1");
        assertEquals(new RetryMetadata(7, 2, 5), m);
    }

    @Test
    void backoffDoublesAndIsCapped() {
        assertEquals(1_000, SeekRetryConsumer.backoffFor(1));
        assertEquals(2_000, SeekRetryConsumer.backoffFor(2));
        assertEquals(8_000, SeekRetryConsumer.backoffFor(4));
        assertEquals(60_000, SeekRetryConsumer.backoffFor(10));
        assertEquals(60_000, SeekRetryConsumer.backoffFor(100));
    }
}
