package us.dot.its.jpo.ode.mec.deposit.provider;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import us.dot.its.jpo.ode.mec.deposit.utils.mqtt.EtxMqttProtobufBuilder;

class ProviderPayloadEncoderTest {
  private static final byte[] MESSAGE = {0x00, 0x12, (byte) 0xAB};
  private static final byte[] SIGNED_MESSAGE = {0x03, (byte) 0x81, 0x00};
  private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

  private static Optional<byte[]> encode(String format, String encoding) {
    return ProviderPayloadEncoder.encode(MESSAGE, format, encoding, NOW, 42.0, -83.0);
  }

  @Test
  void uperFormatsAreSentAsIs() {
    assertArrayEquals(MESSAGE, encode("UNSIGNED_UPER", "BINARY").orElseThrow());
    assertArrayEquals(MESSAGE, encode("IEEE1609_2_SIGNED_UPER", null).orElseThrow());
  }

  @Test
  void hexIsAnAsciiString() {
    assertEquals("0012ab",
        new String(encode("UNSIGNED_UPER", "HEX").orElseThrow(), StandardCharsets.US_ASCII));
  }

  @Test
  void geoRoutedIsWrappedInProtobuf() {
    assertArrayEquals(
        EtxMqttProtobufBuilder.buildGeoRoutedMsg(MESSAGE, NOW, 42.0, -83.0).toByteArray(),
        encode("GEO_ROUTED_PROTO_UNSIGNED_UPER", "BINARY").orElseThrow());
  }

  @Test
  void unknownValuesAreSkipped() {
    assertTrue(encode("NEW_FORMAT", "BINARY").isEmpty());
    assertTrue(encode(null, "BINARY").isEmpty());
    assertTrue(encode("UNSIGNED_UPER", "BASE64").isEmpty());
  }

  @Test
  void detectsSignedAndUnsignedMismatch() {
    assertTrue(ProviderPayloadEncoder.matchesFormat(MESSAGE, "UNSIGNED_UPER"));
    assertTrue(ProviderPayloadEncoder.matchesFormat(SIGNED_MESSAGE, "IEEE1609_2_SIGNED_UPER"));
    assertFalse(ProviderPayloadEncoder.matchesFormat(MESSAGE, "IEEE1609_2_SIGNED_UPER"));
    assertFalse(ProviderPayloadEncoder.matchesFormat(SIGNED_MESSAGE, "UNSIGNED_UPER"));
    assertFalse(
        ProviderPayloadEncoder.matchesFormat(SIGNED_MESSAGE, "GEO_ROUTED_PROTO_UNSIGNED_UPER"));
  }
}
