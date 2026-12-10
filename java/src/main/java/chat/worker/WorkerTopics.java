package chat.worker;

import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("worker.topics")
record WorkerTopics(String messages, String blockedUsers, String censorshipRules, String filteredMessages) {

    WorkerTopics {
        var names = new String[]{messages, blockedUsers, censorshipRules, filteredMessages};
        for (String name : names) {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("worker.topics requires all four topic names");
            }
        }
        if (List.of(names).stream().distinct().count() != names.length) {
            throw new IllegalArgumentException("worker.topics requires distinct topic names");
        }
    }
}
