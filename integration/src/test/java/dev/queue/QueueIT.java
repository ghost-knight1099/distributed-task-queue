package dev.queue;

import com.fasterxml.jackson.databind.*;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.awaitility.Awaitility.await;

@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class QueueIT {
    @Container static final PostgreSQLContainer<?> db = new PostgreSQLContainer<>("postgres:17.9-bookworm");
    @Container static final KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.1");
    @Test @Order(1) void infrastructure() {
        assertTrue(db.isRunning() && kafka.isRunning());
    }

    static final ObjectMapper json = new ObjectMapper();
    static final HttpClient client = HttpClient.newHttpClient();
    static final List<Process> children = new ArrayList<>();
    static Process producer, worker;
    static int api, workerPort;
    static Connection sql;

    static int freePort() throws Exception {
        try (var socket = new ServerSocket(0)) { return socket.getLocalPort(); }
    }

    static Process launch(String service, int port) throws Exception {
        var jar = "../" + service + "-service/target/" + service + "-service-1.0.jar";
        var child = new ProcessBuilder(ProcessHandle.current().info().command().orElseThrow(),
            "-Xmx384m", "-jar", jar, "--server.port=" + port, "--spring.profiles.active=demo",
            "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
            "--spring.kafka.consumer.properties.session.timeout.ms=10000",
            "--spring.datasource.url=" + db.getJdbcUrl(),
            "--spring.datasource.username=" + db.getUsername(),
            "--spring.datasource.password=" + db.getPassword())
            .redirectErrorStream(true).redirectOutput(Path.of("target",service+"-"+children.size()+".log").toFile()).start();
        children.add(child);
        return child;
    }

    static void ready(int port) {
        await().ignoreExceptions().atMost(Duration.ofSeconds(100)).until(() ->
            call(port,"/actuator/health",null,null,200).path("status").asText().equals("UP"));
    }

    @BeforeAll static void start() throws Exception {
        sql = DriverManager.getConnection(db.getJdbcUrl(),db.getUsername(),db.getPassword());
        api = freePort();
        producer = launch("producer",api);
        workerPort = freePort();
        worker = launch("worker",workerPort);
        ready(api);
        ready(workerPort);
    }

    static void kill(Process p) throws Exception {
        assertTrue(p.isAlive());
        assertTrue(p.destroyForcibly().waitFor(15,TimeUnit.SECONDS));
    }

    @AfterAll static void stop() throws Exception {
        for (Process child : children) if (child.isAlive()) kill(child);
        if (sql != null) sql.close();
    }

    static JsonNode call(int port,String path,String body,String key,int expected) throws Exception {
        var req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+port+path))
            .timeout(Duration.ofSeconds(10));
        if (key != null) req.header("Idempotency-Key",key);
        if (body != null) req.header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body));
        var res = client.send(req.build(),HttpResponse.BodyHandlers.ofString());
        assertEquals(expected,res.statusCode(),res.body());
        return json.readTree(res.body());
    }

    static final String URL="/api/v1/tasks";
    static final String COUNT="{\"type\":\"WORD_COUNT\",\"payload\":{\"text\":\"one two\"}}";

    static String submit(String body,String key) throws Exception {
        return call(api,URL,body,key,202).required("id").asText();
    }

    static JsonNode status(String id) throws Exception {
        return call(api,URL+"/"+id,null,null,200);
    }

    static void verify(String id,String state,int attempts) throws Exception {
        await().atMost(Duration.ofSeconds(75)).until(() -> status(id).path("status").asText().equals(state));
        assertEquals(attempts,status(id).required("attempts").asInt());
    }

    static void execute(String statement) throws Exception {
        try (var s=sql.createStatement()) { s.execute(statement); }
    }

    static boolean exists(String query) throws Exception {
        try (var s=sql.createStatement(); var rs=s.executeQuery(query)) { return rs.next(); }
    }

    @Test @Order(2) void apiAndConcurrentDuplicates() throws Exception {
        try (var pool=Executors.newFixedThreadPool(8)) {
            List<Future<String>> futures=new ArrayList<>();
            for(int i=0;i<8;i++) futures.add(pool.submit(() -> submit(COUNT,"same")));
            String id=futures.getFirst().get();
            for(var f:futures) assertEquals(id,f.get());
            verify(id,"SUCCESS",1);
            assertEquals(2,status(id).at("/result/words").asInt());
        }
        call(api,URL,COUNT.replace("one","three"),"same",409);
        call(api,URL,COUNT.replace("WORD_COUNT","EXEC"),null,400);
        call(api,URL+"?size=101",null,null,400);
        call(api,URL+"/"+UUID.randomUUID(),null,null,404);
        assertEquals(1,call(api,URL+"?status=SUCCESS",null,null,200).size());
        String hash=submit(COUNT.replace("WORD_COUNT","SHA256").replace("one two","abc"),null);
        verify(hash,"SUCCESS",1);
        assertEquals("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            status(hash).at("/result/sha256").asText());
    }

    @Test @Order(3) void retriesAndDeadLetters() throws Exception {
        var body="{\"type\":\"TEST_FAILURE\",\"payload\":{\"mode\":\"%s\"}}";
        String permanent=submit(body.formatted("permanent"),null);
        String recovered=submit(body.formatted("transient"),null);
        long start=System.nanoTime();
        String exhausted=submit(body.formatted("exhaust"),null);
        verify(permanent,"FAILED",1);
        verify(recovered,"SUCCESS",3);
        verify(exhausted,"FAILED",4);
        assertTrue(System.nanoTime()-start>=Duration.ofSeconds(7).toNanos());
        var letters=new HashMap<String,Integer>();
        try(var reader=reader("tasks.dlt")) {
            await().pollInSameThread().atMost(Duration.ofSeconds(30)).until(() -> {
                for(var r:reader.poll(Duration.ofSeconds(1)))
                    letters.put(r.key(),json.readTree(r.value()).required("attempt").asInt());
                return letters.size()>=2;
            });
        }
        assertEquals(Map.of(permanent,1,exhausted,4),letters);
    }

    static KafkaConsumer<String,String> reader(String topic) {
        var reader=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",kafka.getBootstrapServers(),
            "group.id",UUID.randomUUID().toString(),"auto.offset.reset","earliest"),
            new StringDeserializer(),new StringDeserializer());
        reader.subscribe(List.of(topic));
        return reader;
    }

    // Hold an advisory lock in the test session. A trigger in the disposable DB
    // blocks the application's transaction precisely before its final update.
    static void interruptUpdate(String table,String condition,Process process) throws Exception {
        execute("""
            create or replace function pause_commit() returns trigger language plpgsql as $$
            begin perform pg_advisory_xact_lock(712); return NEW; end $$;
            select pg_advisory_lock(712);
            """);
        execute("create trigger pause before update on "+table+
            " for each row when ("+condition+") execute function pause_commit()");
        try {
            String id=submit(COUNT,table);
            await().atMost(Duration.ofSeconds(30)).until(() ->
                exists("select 1 from pg_locks where locktype='advisory' and not granted and objid=712"));
            if(table.equals("tasks")) verify(id,"PROCESSING",0);
            else verify(id,"SUCCESS",1);
            kill(process);
        } finally {
            // Postgres can finish a statement after a client disconnect. The
            // abandoned transaction rolls back because COMMIT was never sent.
            execute("select pg_advisory_unlock(712)");
            execute("drop trigger pause on "+table);
        }
    }

    @Test @Order(4) void workerCrashBeforeResultCommit() throws Exception {
        interruptUpdate("tasks","new.status='SUCCESS'",worker);
        String id=submit(COUNT,"tasks");
        verify(id,"PROCESSING",0);
        worker=launch("worker",workerPort);
        ready(workerPort);
        verify(id,"SUCCESS",1);
    }

    @Test @Order(5) void publisherCrashAfterBrokerAck() throws Exception {
        interruptUpdate("outbox","new.published_at is not null",producer);
        assertTrue(exists("select 1 from outbox where published_at is null"));
        producer=launch("producer",api);
        ready(api);
        String id=submit(COUNT,"outbox");
        var events=new ArrayList<String>();
        try(var reader=reader("tasks")) {
            await().pollInSameThread().atMost(Duration.ofSeconds(30)).until(() -> {
                for(var r:reader.poll(Duration.ofSeconds(1)))
                    if(id.equals(r.key())) events.add(json.readTree(r.value()).required("eventId").asText());
                return events.size()>=2;
            });
        }
        assertEquals(events.getFirst(),events.getLast());
        assertFalse(exists("select 1 from outbox where published_at is null"));
        verify(id,"SUCCESS",1);
    }

    @Test @Order(6) void twoWorkersSharePartitions() throws Exception {
        int second=freePort();
        var extra=launch("worker",second);
        ready(second);
        try(var admin=org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers",kafka.getBootstrapServers()))) {
            await().atMost(Duration.ofSeconds(40)).until(() -> {
                var group=admin.describeConsumerGroups(List.of("queue-workers")).all().get().get("queue-workers");
                return group.members().size()==2 && group.members().stream().allMatch(m ->
                    m.assignment().topicPartitions().stream().anyMatch(t -> t.topic().equals("tasks")));
            });
            double baseline=completed(workerPort);
            var ids=new HashSet<String>();
            try(var pool=Executors.newFixedThreadPool(8)) {
                List<Future<String>> jobs=new ArrayList<>();
                for(int i=0;i<48;i++) jobs.add(pool.submit(() ->
                    submit("{\"type\":\"SLEEP\",\"payload\":{\"ms\":50}}",null)));
                for(var job:jobs) ids.add(job.get());
            }
            assertEquals(48,ids.size());
            await().atMost(Duration.ofSeconds(30)).until(() -> !exists("select 1 from tasks where type='SLEEP' and (status<>'SUCCESS' or attempts<>1)"));
            double first=completed(workerPort)-baseline, other=completed(second);
            System.out.println("Worker completions: "+first+" and "+other);
            assertTrue(first>0 && other>0);
            assertEquals(48,first+other);
            await().atMost(Duration.ofSeconds(15)).until(() -> {
                var offsets=admin.listConsumerGroupOffsets("queue-workers").partitionsToOffsetAndMetadata().get();
                var latest=new HashMap<org.apache.kafka.common.TopicPartition,org.apache.kafka.clients.admin.OffsetSpec>();
                for(int i=0;i<6;i++) latest.put(new org.apache.kafka.common.TopicPartition("tasks",i),
                    org.apache.kafka.clients.admin.OffsetSpec.latest());
                return admin.listOffsets(latest).all().get().entrySet().stream().allMatch(e ->
                    e.getValue().offset()==0 || offsets.containsKey(e.getKey()) &&
                    offsets.get(e.getKey()).offset()==e.getValue().offset());
            });
            verify(submit(COUNT,"outbox"),"SUCCESS",1);
        } finally { kill(extra); }
    }

    static double completed(int port) throws Exception {
        return call(port,"/actuator/metrics/tasks.completed",null,null,200).at("/measurements/0/value").asDouble();
    }
}
