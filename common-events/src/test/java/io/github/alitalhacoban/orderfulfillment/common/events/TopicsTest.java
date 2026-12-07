package io.github.alitalhacoban.orderfulfillment.common.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

class TopicsTest {

    private static final Pattern TOPIC_NAME = Pattern.compile(
            "^(order|inventory|payment|shipping|notification)\\.[a-z]+(-[a-z]+)*\\.(command|reply|event)\\.v[1-9]\\d*$");

    @Test
    void topics_allConstants_matchNamingConvention() {
        assertThat(topicNames())
                .isNotEmpty()
                .allSatisfy(name -> assertThat(name).matches(TOPIC_NAME));
    }

    @Test
    void topics_allConstants_areUnique() {
        assertThat(topicNames()).doesNotHaveDuplicates();
    }

    private static List<String> topicNames() {
        return Arrays.stream(Topics.class.getDeclaredFields())
                .filter(field -> Modifier.isPublic(field.getModifiers()))
                .filter(field -> Modifier.isStatic(field.getModifiers()))
                .filter(field -> field.getType() == String.class)
                .map(TopicsTest::read)
                .toList();
    }

    private static String read(Field field) {
        try {
            return (String) field.get(null);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }
}
