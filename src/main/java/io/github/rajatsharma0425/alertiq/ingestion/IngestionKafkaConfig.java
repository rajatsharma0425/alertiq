package io.github.rajatsharma0425.alertiq.ingestion;
import io.github.rajatsharma0425.alertiq.common.KafkaTopics;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.apache.kafka.clients.admin.NewTopic;

@Configuration
public class IngestionKafkaConfig {

    @Bean
    NewTopic alertsRawTopic(
        @Value("${alertiq.kafka.alerts-raw.replicas:1}") int replicas,
        @Value("${alertiq.kafka.alerts-raw.partitions}") int partitionCount){
        return TopicBuilder.name(KafkaTopics.ALERTS_RAW)
            .partitions(partitionCount)
            .replicas(replicas)
            .build();
    }
    
}
