package org.lich.shopping.cart.pub.event.v1.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Optional: lets the app create its own topics (handy when running against a bare broker).
 * With the docker-compose stack the {@code topics-init} service already does this, so it is off by default.
 */
@Configuration
@ConditionalOnProperty(prefix = "app.topics", name = "create-on-startup", havingValue = "true")
public class TopicsConfig {

    @Bean
    KafkaAdmin.NewTopics cartEventTopics(AppTopicsProperties topics) {
        return new KafkaAdmin.NewTopics(topics.all().stream()
                .map(name -> TopicBuilder.name(name)
                        .partitions(topics.partitions())
                        .replicas(topics.replicas())
                        .build())
                .toArray(NewTopic[]::new));
    }
}
