package io.github.alitalhacoban.orderfulfillment.common.events;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class MessageTypeTest {

    @Test
    void topicSegment_eachType_returnsLowercaseName() {
        assertThat(MessageType.COMMAND.topicSegment()).isEqualTo("command");
        assertThat(MessageType.REPLY.topicSegment()).isEqualTo("reply");
        assertThat(MessageType.EVENT.topicSegment()).isEqualTo("event");
    }
}
