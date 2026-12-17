package com.minikafka;

import java.util.Locale;
import java.util.Set;

final class TopicNames {
    private static final Set<String> RESERVED_WINDOWS_NAMES = Set.of(
            "CON", "PRN", "AUX", "NUL",
            "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
            "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9");

    private TopicNames() {
    }

    static void validate(String topicName) {
        if (topicName == null || topicName.isEmpty() || topicName.length() > 249) {
            throw new IllegalArgumentException("topic name must contain 1 to 249 characters");
        }
        if (topicName.equals(".") || topicName.equals("..")
                || topicName.endsWith(".")) {
            throw new IllegalArgumentException("topic name must not be a path component");
        }
        for (int i = 0; i < topicName.length(); i++) {
            char character = topicName.charAt(i);
            if (!(character >= 'a' && character <= 'z')
                    && !(character >= 'A' && character <= 'Z')
                    && !(character >= '0' && character <= '9')
                    && character != '.' && character != '_' && character != '-') {
                throw new IllegalArgumentException(
                        "topic name contains an unsafe filesystem character");
            }
        }
        String filesystemBaseName = topicName.split("\\.", 2)[0].toUpperCase(Locale.ROOT);
        if (RESERVED_WINDOWS_NAMES.contains(filesystemBaseName)) {
            throw new IllegalArgumentException("topic name is a reserved filesystem name");
        }
    }
}
