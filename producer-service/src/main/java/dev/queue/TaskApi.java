package dev.queue;
import java.util.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.data.domain.*;
import org.springframework.core.env.Environment;
import io.micrometer.core.instrument.MeterRegistry;

@RestController
@RequestMapping("/api/v1/tasks")
class TaskApi {
 private final Tasks tasks;
 private final Outbox outbox;
 private final boolean demo;
 private final MeterRegistry metrics;

 TaskApi(Tasks tasks, Outbox outbox, Environment env, MeterRegistry metrics) {
  this.tasks=tasks;
  this.outbox=outbox;
  this.demo=env.matchesProfiles("demo");
  this.metrics=metrics;
 }

 record Receipt(UUID id, String statusUrl) {}

 @PostMapping
 @ResponseStatus(HttpStatus.ACCEPTED)
 @Transactional
 public Receipt submit(@RequestBody Submission request,
     @RequestHeader(name="Idempotency-Key",required=false) String key) {
  if(!request.valid(demo) || key!=null && !key.matches("[A-Za-z0-9_.:-]{1,128}"))
   throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid task or key");
  UUID id=UUID.randomUUID();
  JdbcTemplate db=outbox.db();
  int inserted=db.update("""
    insert into tasks(id,type,payload,idem) values(?,?,?::jsonb,?)
    on conflict(idem) do nothing
    """,id,request.type(),request.payload().toString(),key);
  if(inserted==0) {
   var matches=db.queryForList("select id from tasks where idem=? and type=? and payload=?::jsonb",
       UUID.class,key,request.type(),request.payload().toString());
   if(matches.isEmpty()) throw new ResponseStatusException(HttpStatus.CONFLICT,"Key already used for another request");
   id=matches.getFirst();
  } else {
   outbox.enqueue(get(id),0);
   metrics.counter("tasks.accepted").increment();
  }
  return new Receipt(id,"/api/v1/tasks/"+id);
 }

 @GetMapping("/{id}")
 public Task get(@PathVariable UUID id) {
  return tasks.findById(id).orElseThrow(()->new ResponseStatusException(HttpStatus.NOT_FOUND));
 }

 @GetMapping
 public List<Task> list(@RequestParam(required=false) String status,
      @RequestParam(defaultValue="0") int page,@RequestParam(defaultValue="20") int size) {
  if(page<0 || page>10000 || size<1 || size>100 || status!=null &&
      !Set.of("PENDING","RETRY_PENDING","PROCESSING","FAILED","SUCCESS").contains(status))
   throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid page, size or status");
  var bounds=PageRequest.of(page,size,Sort.Direction.DESC,"createdAt","id");
  return (status==null?tasks.findAll(bounds):tasks.findByStatus(status,bounds)).getContent();
 }
}
