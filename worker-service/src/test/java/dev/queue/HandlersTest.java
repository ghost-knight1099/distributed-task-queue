package dev.queue;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.ObjectMapper;

class HandlersTest {
 @Test void deterministic() throws Exception {
  var t=new Task();
  t.type="WORD_COUNT";
  t.payload=new ObjectMapper().createObjectNode().put("text"," a  b\nc");
  assertEquals(3L,Handlers.run(t,false).get("words"));
  t.type="SHA256";
  assertEquals(Handlers.run(t,false),Handlers.run(t,false));
 }
}
