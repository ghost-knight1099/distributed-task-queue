package dev.queue;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.jdbc.core.JdbcTemplate;
import java.util.concurrent.TimeUnit;

@Component
class Publisher {
 private final JdbcTemplate db;
 private final KafkaTemplate<String,String> kafka;

 Publisher(JdbcTemplate db,KafkaTemplate<String,String> kafka) {
  this.db=db;
  this.kafka=kafka;
 }

 @Scheduled(fixedDelay=100)
 @Transactional(rollbackFor=Exception.class)
 public void publish() throws Exception {
  var rows=db.queryForList("""
    select * from outbox where published_at is null and due<=now()
    order by due limit 50 for update skip locked
    """);
  for(var row:rows) {
   kafka.send(row.get("topic").toString(),row.get("task_id").toString(),
      row.get("payload").toString()).get(10,TimeUnit.SECONDS);
   db.update("update outbox set published_at=now() where event_id=?",row.get("event_id"));
  }
 }
}
