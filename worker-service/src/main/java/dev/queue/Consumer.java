package dev.queue;
import org.springframework.stereotype.Component;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.core.env.Environment;
import org.slf4j.LoggerFactory;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

@Component
record Consumer(Tasks tasks,Outbox outbox,TransactionTemplate tx,
                KafkaTemplate<String,String> kafka,Environment env,MeterRegistry metrics) {

 @KafkaListener(topics={"tasks","tasks.retry"},groupId="queue-workers")
 public void consume(String body) throws Exception {
  var event=outbox.json().readValue(body,Event.class);
  if(event.schemaVersion()!=1) throw new IllegalArgumentException("Unsupported schema");
  // Visible progress marker. Redelivery may resume PROCESSING after a crash.
  int found=outbox.db().update("""
    update tasks set status='PROCESSING',updated_at=now()
    where id=? and attempts=? and status in ('PENDING','PROCESSING','RETRY_PENDING')
    """,event.taskId(),event.attempt()-1);
  if(found==0) return;
  long start=System.nanoTime();
  String status=tx.execute(transaction -> execute(event,body));
  if(status==null) return;
  metrics.timer("tasks.duration").record(System.nanoTime()-start,TimeUnit.NANOSECONDS);
  metrics.counter(switch(status) {
   case "SUCCESS" -> "tasks.completed";
   case "FAILED" -> "tasks.failed";
   default -> "tasks.retried";
  }).increment();
  LoggerFactory.getLogger(Consumer.class).atInfo().addKeyValue("taskId",event.taskId())
    .addKeyValue("eventId",event.eventId()).addKeyValue("attempt",event.attempt())
    .addKeyValue("status",status).log("Task handled");
 }

 private String execute(Event event,String body) {
  outbox.db().queryForObject("select 1 from tasks where id=? for update",Integer.class,event.taskId());
  var task=tasks.findById(event.taskId()).orElseThrow();
  if(!task.status.equals("PROCESSING") || task.attempts+1!=event.attempt()) return null;
  task.attempts++;
  try {
   task.result=outbox.json().valueToTree(Handlers.run(task,env.matchesProfiles("demo")));
   task.status="SUCCESS";
   task.error=null;
  } catch(Handlers.Retryable | Handlers.Permanent failure) {
   boolean retry=failure instanceof Handlers.Retryable;
   task.error=retry?"Transient failure":"Permanent failure";
   if(retry && task.attempts<4) {
    task.status="RETRY_PENDING";
    outbox.enqueue(task,1<<(task.attempts-1));
   } else {
    try {
     kafka.send("tasks.dlt",task.id.toString(),body).get(10,TimeUnit.SECONDS);
    } catch(Exception unavailable) {
     throw new IllegalStateException("DLT acknowledgement unavailable",unavailable);
    }
    task.status="FAILED";
   }
  } catch(Exception unexpected) {
   throw new IllegalStateException("Handler interrupted or unavailable",unexpected);
  }
  task.updatedAt=Instant.now();
  return task.status;
 }
}
