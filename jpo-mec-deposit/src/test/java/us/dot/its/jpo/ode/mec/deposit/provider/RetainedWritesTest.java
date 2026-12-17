package us.dot.its.jpo.ode.mec.deposit.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class RetainedWritesTest {
  private final Clock clock = mock(Clock.class);
  private final List<String> sent = new ArrayList<>();
  private int discarded;
  private int tokens;
  private final RetainedWrites writes = new RetainedWrites(clock, this::send, () -> discarded++);

  private void send(String topic, byte[] payload, int qos, Long expiry) {
    if (tokens == 0) {
      throw new MessageNotSentException("disconnected");
    }
    if (tokens < 0 && payload.length > 0) {
      throw new MessageNotSentException("rate_limit");
    }
    sent.add(topic + "/" + payload.length + "/" + expiry);
  }

  private void queue(String topic, Long expiry) {
    byte[] payload = expiry == null ? new byte[0] : new byte[] {1};
    assertThrows(MessageNotSentException.class, () -> writes.publish(topic, payload, 1, expiry));
  }

  @Test
  void reconnectSendsOnlyLatestStateAndPreservesDeadline() {
    when(clock.instant()).thenReturn(Instant.EPOCH);
    queue("a", 60L);
    queue("a", null);
    queue("b", 60L);
    queue("c", 5L);
    writes.retry();
    tokens = 1;
    when(clock.instant()).thenReturn(Instant.ofEpochSecond(10));
    writes.retry();
    writes.retry();
    assertEquals(List.of("a/0/null", "b/1/50"), sent);
    assertEquals(1, discarded);
  }

  @Test
  void throttledBurstDoesNotBlockClearsOrReplaySupersededValues() {
    when(clock.instant()).thenReturn(Instant.EPOCH);
    for (int i = 0; i < 500; i++) {
      queue("cell" + i, 600L);
    }
    queue("removed", null);
    tokens = -1;
    writes.retry();
    assertEquals(List.of("removed/0/null"), sent);
    tokens = 1;
    writes.publish("cell0", new byte[0], 1, null);
    writes.retry();
    assertEquals(501, sent.size());
    assertEquals("cell1/1/600", sent.get(2));
  }

  @Test
  void boundsBacklogAndAbandonsOldClears() {
    when(clock.instant()).thenReturn(Instant.EPOCH);
    for (int i = 0; i <= 4096; i++) {
      queue("topic" + i, null);
    }
    assertEquals(1, discarded);
    when(clock.instant()).thenReturn(Instant.ofEpochSecond(300));
    writes.retry();
    assertEquals(4097, discarded);
  }
}
