package org.lich.shopping.cart.pub.event.v1.producer;

import org.lich.shopping.cart.pub.event.v1.config.AppTopicsProperties;
import org.springframework.stereotype.Component;

/** Maps (pattern, serde) to a topic name. */
@Component
public class TopicResolver {

    private final AppTopicsProperties topics;

    public TopicResolver(AppTopicsProperties topics) {
        this.topics = topics;
    }

    public String resolve(ProducerMode pattern, SerdeType serde) {
        boolean json = serde == SerdeType.JSON_SCHEMA;
        return switch (pattern) {
            case REAL_TIME -> json ? topics.realtimeJson() : topics.realtimeString();
            case BATCH -> json ? topics.batchJson() : topics.batchString();
            case MICRO_BATCH -> json ? topics.microBatchJson() : topics.microBatchString();
        };
    }
}
