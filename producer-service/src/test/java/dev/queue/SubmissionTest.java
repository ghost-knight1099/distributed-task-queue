package dev.queue;
import org.junit.jupiter.api.Test;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import static org.junit.jupiter.api.Assertions.*;

class SubmissionTest {
 @Test void restrictInput() {
  var json=JsonNodeFactory.instance;
  assertFalse(new Submission("SLEEP",json.objectNode().put("ms",501)).valid(false));
  assertFalse(new Submission("SHA256",json.objectNode().put("text","x".repeat(16384))).valid(false));
  assertFalse(new Submission("TEST_FAILURE",json.objectNode().put("mode","permanent")).valid(false));
  assertTrue(new Submission("WORD_COUNT",json.objectNode().put("text","hello")).valid(false));
 }
}
