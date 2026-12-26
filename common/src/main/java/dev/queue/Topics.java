package dev.queue;
import org.springframework.context.annotation.*;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
class Topics {
 @Bean KafkaAdmin.NewTopics queueTopics() {
  return new KafkaAdmin.NewTopics(
   TopicBuilder.name("tasks").partitions(6).replicas(1).build(),
   TopicBuilder.name("tasks.retry").partitions(6).replicas(1).build(),
   TopicBuilder.name("tasks.dlt").partitions(6).replicas(1).build());
 }

 // An infrastructure failure must never silently skip a record.
 @Bean DefaultErrorHandler redelivery() {
  var handler=new DefaultErrorHandler(new FixedBackOff(1500,FixedBackOff.UNLIMITED_ATTEMPTS));
  handler.setClassifications(java.util.Map.of(Exception.class,true),true);
  return handler;
 }
}
