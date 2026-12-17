package com.kafka101.seekretry;

/**
 * Retry progress for the failing message at the head of a partition, stored in the
 * offset commit's metadata string so it survives a crash or a rebalance.
 * <p>
 * Format: {@code retry;offset=42;attempts=2;retryAt=1734000000000}.
 * The broker limits metadata to {@code offset.metadata.max.bytes} (4 KB by default).
 *
 * @param offset   offset of the failing message (the committed offset points at it)
 * @param attempts how many times it has failed so far
 * @param retryAt  when the next attempt is due, in epoch milliseconds
 */
public record RetryMetadata(long offset, int attempts, long retryAt) {

    private static final String PREFIX = "retry;";

    public String encode() {
        return PREFIX + "offset=" + offset + ";attempts=" + attempts + ";retryAt=" + retryAt;
    }

    /**
     * Parses commit metadata. Returns null if there's no retry marker, it's malformed,
     * or it refers to a different message than the committed offset points at
     * (for example, after someone reset the group's offsets by hand).
     */
    public static RetryMetadata decode(long committedOffset, String metadata) {
        if (metadata == null || !metadata.startsWith(PREFIX)) {
            return null;
        }
        long offset = -1;
        int attempts = -1;
        long retryAt = 0;
        try {
            for (String part : metadata.substring(PREFIX.length()).split(";")) {
                int eq = part.indexOf('=');
                if (eq < 0) continue;
                String key = part.substring(0, eq);
                String value = part.substring(eq + 1);
                switch (key) {
                    case "offset" -> offset = Long.parseLong(value);
                    case "attempts" -> attempts = Integer.parseInt(value);
                    case "retryAt" -> retryAt = Long.parseLong(value);
                    default -> { /* ignore unknown fields so the format can grow */ }
                }
            }
        } catch (NumberFormatException e) {
            return null;
        }
        if (offset != committedOffset || attempts < 1) {
            return null;
        }
        return new RetryMetadata(offset, attempts, retryAt);
    }
}
