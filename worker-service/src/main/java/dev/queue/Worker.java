package dev.queue;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class Worker {
 public static void main(String[] args) {
  var app = new SpringApplication(Worker.class);
  app.setAdditionalProfiles("worker");
  app.run(args);
 }
}
