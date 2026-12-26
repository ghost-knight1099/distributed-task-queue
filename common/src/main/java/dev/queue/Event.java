package dev.queue;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.UUID;

public record Event(UUID eventId, int schemaVersion, UUID taskId, String taskType,
                    JsonNode payload, Instant createdAt, int attempt) {
 public static Event next(Task task) {
  return new Event(UUID.randomUUID(),1,task.id,task.type,task.payload,Instant.now(),task.attempts+1);
 }
}
