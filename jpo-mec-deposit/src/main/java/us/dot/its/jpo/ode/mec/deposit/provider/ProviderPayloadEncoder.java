package us.dot.its.jpo.ode.mec.deposit.provider;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import org.bouncycastle.util.encoders.Hex;
import org.springframework.lang.Nullable;
import us.dot.its.jpo.ode.mec.deposit.utils.mqtt.EtxMqttProtobufBuilder;

/**
 * Builds MQTT payloads in the format and encoding a provider expects.
 */
public final class ProviderPayloadEncoder {
  static final String UNSIGNED = "UNSIGNED_UPER";
  static final String SIGNED = "IEEE1609_2_SIGNED_UPER";
  static final String GEO_ROUTED = "GEO_ROUTED_PROTO_UNSIGNED_UPER";

  private ProviderPayloadEncoder() {}

  /**
   * Wraps and encodes a message. Messages are not signed here: a signed format publishes the bytes
   * as received.
   *
   * @param encoding BINARY, HEX, or null for BINARY
   * @return the payload, or empty if the format or encoding isn't supported
   */
  public static Optional<byte[]> encode(byte[] message, String format, @Nullable String encoding,
      Instant timestamp, @Nullable Double latitude, @Nullable Double longitude) {
    if (format == null) {
      return Optional.empty();
    }
    byte[] wrapped = switch (format) {
      case UNSIGNED, SIGNED -> message;
      case GEO_ROUTED -> EtxMqttProtobufBuilder
          .buildGeoRoutedMsg(message, timestamp, latitude, longitude).toByteArray();
      default -> null;
    };
    if (wrapped == null) {
      return Optional.empty();
    }
    return switch (encoding == null ? "BINARY" : encoding) {
      case "BINARY" -> Optional.of(wrapped);
      case "HEX" ->
        Optional.of(Hex.toHexString(wrapped).getBytes(StandardCharsets.US_ASCII));
      default -> Optional.empty();
    };
  }

  /**
   * Whether the message is signed exactly when the format says it should be. Signed IEEE 1609.2 data
   * starts with protocol version 3 and the signedData choice, 0x81.
   */
  public static boolean matchesFormat(byte[] message, String format) {
    boolean signed =
        message.length >= 2 && message[0] == 0x03 && message[1] == (byte) 0x81;
    return signed == SIGNED.equals(format);
  }
}
