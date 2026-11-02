package io.github.damiangrudzien.cursus.core.internal;

/**
 * Header names the publishers treat specially. The library's control headers
 * ({@value #CONTROL_PREFIX}…) are read but never forwarded. A publisher's standard headers
 * ({@code outbox-event-id} and the like) always carry the library's value, and an event header of
 * the same name is dropped: applications often copy request headers into the event, and a caller
 * must not be able to fake the id that consumers deduplicate by.
 */
public final class OutboxHeaderNames {

    /** Prefix of the library's control headers, which are never forwarded. */
    public static final String CONTROL_PREFIX = "_outbox_";

    private OutboxHeaderNames() {
    }

    /** Whether {@code name} is one of the library's control headers. */
    public static boolean isControl(String name) {
        return name.startsWith(CONTROL_PREFIX);
    }
}
