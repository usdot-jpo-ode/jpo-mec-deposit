package us.dot.its.jpo.ode.mec.deposit.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HexFormat;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class TimPacketIdTest {
  /** A geofence TIM; its packet ID is the start of the deployment's geofence ID. */
  private static final String TIM = "001f3b602787de19f9ee184339cf03e4080c0000fd4f048617730007"
      + "a53352d924f584d5d03d80361600026007e902809b00014900050680000808046a02";

  private static byte[] hex(String hex) {
    return HexFormat.of().parseHex(hex);
  }

  @Test
  void readsThePacketId() {
    assertEquals(Optional.of("19F9EE184339CF03E4"), TimPacketId.of(hex(TIM)));
  }

  @Test
  void readsThePacketIdWithoutATimeStampOrWithATwoByteLength() {
    // Extension 0, presence bits 0100 (packetID only), msgCnt 0, then the packet ID.
    assertEquals(Optional.of("0102030405060708FF"),
        TimPacketId.of(hex("001f0b" + "200" + "0102030405060708FF" + "0")));
    // The same TIM with a two-byte length.
    assertEquals(Optional.of("0102030405060708FF"),
        TimPacketId.of(hex("001f800b" + "200" + "0102030405060708FF" + "0")));
  }

  @Test
  void emptyWhenThereIsNoPacketIdOrItIsNotATim() {
    assertTrue(TimPacketId.of(hex("001f05" + "4000000000")).isEmpty());
    assertTrue(TimPacketId.of(hex("0012" + TIM.substring(4))).isEmpty());
    assertTrue(TimPacketId.of(hex(TIM.substring(0, 20))).isEmpty());
    assertTrue(TimPacketId.of(new byte[0]).isEmpty());
    assertTrue(TimPacketId.of(null).isEmpty());
  }
}
