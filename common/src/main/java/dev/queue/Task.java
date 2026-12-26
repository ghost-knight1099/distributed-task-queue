package dev.queue;
import jakarta.persistence.*;
import java.time.Instant;
import java.util.UUID;
import com.fasterxml.jackson.databind.JsonNode;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
@Table(name="tasks")
public class Task {
 @Id public UUID id;
 public String type, status, error;
 public int attempts;
 public Instant createdAt, updatedAt;
 @JdbcTypeCode(SqlTypes.JSON) public JsonNode result;
 @JdbcTypeCode(SqlTypes.JSON) public JsonNode payload;
}
