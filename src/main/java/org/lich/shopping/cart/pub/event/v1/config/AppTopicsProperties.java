package org.lich.shopping.cart.pub.event.v1.config;

import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Topic names per (pattern, serde) .
 *  Refer, application.yml for create-on-startup option
 **/
@ConfigurationProperties(prefix = "app.topics")
public record AppTopicsProperties(
        String realtimeJson,
        String realtimeString,
        String batchJson,
        String batchString,
        String microBatchJson,
        String microBatchString,
        int partitions,
        short replicas,
        boolean createOnStartup) {

    public List<String> all() {
        return List.of(realtimeJson, realtimeString, batchJson, batchString, microBatchJson, microBatchString);
    }
}
