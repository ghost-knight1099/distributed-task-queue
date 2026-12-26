package dev.queue;
import java.security.*;
import java.util.HexFormat;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;
import java.util.Map;

class Handlers {
 static class Retryable extends RuntimeException {}
 static class Permanent extends RuntimeException {}
 private static final Pattern WORD=Pattern.compile("(?U)\\S+");

 static Map<String,?> run(Task task,boolean demo) throws Exception {
  String text=task.payload.path("text").asText();
  return switch(task.type) {
   case "WORD_COUNT" -> Map.of("words",WORD.matcher(text).results().count());
   case "SHA256" -> Map.of("sha256",HexFormat.of().formatHex(
     MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8))));
   case "SLEEP" -> {
    int ms=task.payload.path("ms").asInt();
    if(ms<0 || ms>500) throw new Permanent();
    Thread.sleep(ms);
    yield Map.of("ms",ms);
   }
   case "TEST_FAILURE" -> {
    String mode=task.payload.path("mode").asText();
    if(!demo || mode.equals("permanent")) throw new Permanent();
    if(mode.equals("exhaust") || task.attempts<3) throw new Retryable();
    yield Map.of("recovered",true);
   }
   default -> throw new Permanent();
  };
 }
}
