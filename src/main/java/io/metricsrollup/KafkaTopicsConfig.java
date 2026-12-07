package io.metricsrollup;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
class KafkaTopicsConfig {

    @Bean
    NewTopic rawTopic(PipelineProperties props) {
        return TopicBuilder.name(props.rawTopic()).partitions(props.partitions()).replicas(1).build();
    }

    @Bean
    NewTopic dlqTopic(PipelineProperties props) {
        return TopicBuilder.name(props.dlqTopic()).partitions(1).replicas(1).build();
    }
}
