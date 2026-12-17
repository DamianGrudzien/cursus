package io.github.damiangrudzien.cursus.core.internal;

import java.util.Set;

/**
 * Header names the publishers treat specially. The library's control headers
 * ({@value #CONTROL_PREFIX}…) are read but never forwarded. The standard headers always carry the
 * library's value, and an event header of the same name is dropped: applications often copy request
 * headers into the event, and a caller must not be able to fake the id that consumers deduplicate by.
 */
public final class OutboxHeaderNames {

    /** Prefix of the library's control headers, which are never forwarded. */
    public static final String CONTROL_PREFIX = "_outbox_";

    /** Standard header: the event id. */
    public static final String EVENT_ID = "outbox-event-id";

    /** Standard header: the event type. */
    public static final String EVENT_TYPE = "outbox-event-type";

    /** Standard header: the aggregate type. */
    public static final String AGGREGATE_TYPE = "outbox-aggregate-type";

    /** Standard header: the aggregate id, sent by publishers whose broker has no message key. */
    public static final String AGGREGATE_ID = "outbox-aggregate-id";

    private static final Set<String> STANDARD = Set.of(EVENT_ID, EVENT_TYPE, AGGREGATE_TYPE, AGGREGATE_ID);

    private OutboxHeaderNames() {
    }

    /** Whether {@code name} is one of the library's control headers. */
    public static boolean isControl(String name) {
        return name.startsWith(CONTROL_PREFIX);
    }

    /** Whether an event header named {@code name} is never forwarded: a control or a standard header. */
    public static boolean isReserved(String name) {
        return isControl(name) || STANDARD.contains(name);
    }
}
