package dev.queue;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class Producer {
 public static void main(String[] args) {
  var app = new SpringApplication(Producer.class);
  app.setAdditionalProfiles("producer");
  app.run(args);
 }
}
