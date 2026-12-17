package us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;
import org.junit.jupiter.api.Test;

class BrokerPublishPayloadTest {

  @Test
  void equalsHashCodeAndToStringComparePayloadByContent() {
    BrokerPublishPayload first = new BrokerPublishPayload(Set.of("a"), new byte[] {1, 2});
    BrokerPublishPayload same = new BrokerPublishPayload(Set.of("a"), new byte[] {1, 2});
    final BrokerPublishPayload diffPayload = new BrokerPublishPayload(Set.of("a"), new byte[] {3});
    final BrokerPublishPayload diffTopics = new BrokerPublishPayload(Set.of("b"), new byte[] {1, 2});
    final BrokerPublishPayload nullPayload = new BrokerPublishPayload(Set.of("a"), null);

    assertEquals(first, first);
    assertEquals(first, same);
    assertEquals(first.hashCode(), same.hashCode());
    assertNotEquals(first, diffPayload);
    assertNotEquals(first, diffTopics);
    assertNotEquals(null, first);
    assertNotEquals("other", first);
    assertTrue(first.toString().contains("2 bytes"));
    assertTrue(nullPayload.toString().contains("payload=null"));
  }
}
