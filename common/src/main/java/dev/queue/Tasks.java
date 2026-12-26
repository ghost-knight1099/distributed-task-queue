package dev.queue;
import java.util.UUID;
import org.springframework.data.domain.*;
import org.springframework.data.jpa.repository.JpaRepository;

public interface Tasks extends JpaRepository<Task,UUID> {
 Slice<Task> findByStatus(String status, Pageable page);
}
