package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTarget;

class DepositMessageTest {

  @Test
  void equalsHashCodeAndToStringCompareBytesByContent() {
    Instant now = Instant.parse("2026-01-01T00:00:00Z");
    Supplier<Set<String>> topics = Set::of;
    List<MessageTarget> targets = List.of();
    DepositMessage first = new DepositMessage(
        EtxMessageType.BSM, new byte[] {1, 2, 3}, now, 39.0, -104.0, targets, topics);
    DepositMessage same = new DepositMessage(
        EtxMessageType.BSM, new byte[] {1, 2, 3}, now, 39.0, -104.0, targets, topics);
    final DepositMessage diffBytes = new DepositMessage(
        EtxMessageType.BSM, new byte[] {4, 5}, now, 39.0, -104.0, targets, topics);
    final DepositMessage nullBytes = new DepositMessage(
        EtxMessageType.TIM, null, now, null, null, targets, topics);

    assertEquals(first, first);
    assertEquals(first, same);
    assertEquals(first.hashCode(), same.hashCode());
    assertNotEquals(first, diffBytes);
    assertNotEquals(first, nullBytes);
    assertNotEquals(null, first);
    assertNotEquals("other", first);
    assertTrue(first.toString().contains("3 bytes"));
    assertTrue(nullBytes.toString().contains("message=null"));
  }
}
