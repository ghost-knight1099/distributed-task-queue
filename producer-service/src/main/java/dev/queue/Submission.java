package dev.queue;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;

record Submission(String type, JsonNode payload) {
 boolean valid(boolean demo) {
  if(type==null || payload==null || !payload.isObject() || payload.size()!=1
      || payload.toString().getBytes(StandardCharsets.UTF_8).length>16384) return false;
  var ms=payload.path("ms");
  return switch(type) {
   case "WORD_COUNT","SHA256" -> payload.path("text").isTextual();
   case "SLEEP" -> ms.isIntegralNumber() && ms.canConvertToInt() && ms.asInt()>=0 && ms.asInt()<=500;
   case "TEST_FAILURE" -> demo && java.util.Set.of("transient","permanent","exhaust").contains(payload.path("mode").asText());
   default -> false;
  };
 }
}
