package io.github.damiangrudzien.cursus.core.internal;

/**
 * Header names the publishers treat specially. An event's own headers are forwarded to the
 * broker, except the library's control headers ({@value #CONTROL_PREFIX}…, e.g. the topic or
 * routing-key override, which the library reads but never forwards) — and a publisher's standard
 * headers ({@code outbox-event-id} and the like) always carry the library's value: an event header
 * of the same name is dropped. Applications often copy incoming request headers into the event;
 * without that rule a caller could set {@code outbox-event-id} and make consumers that deduplicate
 * by it drop or merge events.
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
