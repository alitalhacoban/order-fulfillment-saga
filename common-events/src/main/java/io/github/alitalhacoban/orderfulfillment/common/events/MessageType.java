package io.github.alitalhacoban.orderfulfillment.common.events;

import java.util.Locale;

public enum MessageType {

    COMMAND,
    REPLY,
    EVENT;

    public String topicSegment() {
        return name().toLowerCase(Locale.ROOT);
    }
}
