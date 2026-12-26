package dev.queue;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import com.fasterxml.jackson.databind.ObjectMapper;

@Component
public record Outbox(JdbcTemplate db, ObjectMapper json) {
 public void enqueue(Task task, int delay) {
  var event = Event.next(task);
  db.update("""
    insert into outbox(event_id,task_id,topic,payload,due)
    values(?,?,?,?::jsonb,clock_timestamp()+? * interval '1 second')
    """, event.eventId(), task.id, delay==0?"tasks":"tasks.retry",
    json.valueToTree(event).toString(), delay);
 }
}
