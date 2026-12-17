package us.dot.its.jpo.ode.mec.deposit.utils;

import java.util.HexFormat;
import java.util.Optional;

/**
 * Reads a TIM's {@code packetID} straight from its UPER-encoded J2735 MessageFrame, without
 * decoding the rest of the message.
 *
 * <p>The packet ID sits at a fixed position:
 * <ol>
 * <li>MessageFrame: extension bit, then {@code messageId} (15 bits; 31 for TIM).</li>
 * <li>Open-type length: 1 byte if its first bit is 0, 2 bytes if its first bits are 10.</li>
 * <li>TravelerInformation: extension bit, then presence bits for {@code timeStamp},
 * {@code packetID}, {@code urlB} and {@code regional}, then {@code msgCnt} (7 bits), then
 * {@code timeStamp} (20 bits) if present, then {@code packetID} (9 bytes) if present.</li>
 * </ol>
 *
 * <p>Signed IEEE 1609.2 TIMs wrap the MessageFrame, so they are read as having no packet ID: on a
 * signed topic every TIM in a cell shares the {@code none} topic.
 */
public final class TimPacketId {
  private static final int TIM_MESSAGE_ID = 31;
  private static final int PACKET_ID_BYTES = 9;

  private TimPacketId() {}

  /**
   * Returns the packet ID as upper-case hex, or empty if the bytes aren't an unsigned UPER TIM
   * MessageFrame or the TIM has no packet ID.
   */
  public static Optional<String> of(byte[] messageFrame) {
    if (messageFrame == null) {
      return Optional.empty();
    }
    BitReader in = new BitReader(messageFrame);
    try {
      in.read(1); // MessageFrame extension bit
      if (in.read(15) != TIM_MESSAGE_ID) {
        return Optional.empty();
      }
      // Open-type length determinant; fragmented (11) messages are far larger than a TIM.
      if (in.read(1) == 0) {
        in.read(7);
      } else {
        if (in.read(1) != 0) {
          return Optional.empty();
        }
        in.read(14);
      }
      in.read(1); // TravelerInformation extension bit
      final boolean hasTimeStamp = in.read(1) == 1;
      boolean hasPacketId = in.read(1) == 1;
      in.read(2); // urlB, regional
      if (!hasPacketId) {
        return Optional.empty();
      }
      in.read(7); // msgCnt
      if (hasTimeStamp) {
        in.read(20);
      }
      byte[] packetId = new byte[PACKET_ID_BYTES];
      for (int i = 0; i < PACKET_ID_BYTES; i++) {
        packetId[i] = (byte) in.read(8);
      }
      return Optional.of(HexFormat.of().withUpperCase().formatHex(packetId));
    } catch (IndexOutOfBoundsException e) {
      return Optional.empty();
    }
  }

  /** Reads big-endian bit fields. */
  private static final class BitReader {
    private final byte[] bytes;
    private int bit;

    BitReader(byte[] bytes) {
      this.bytes = bytes;
    }

    int read(int count) {
      int value = 0;
      for (int i = 0; i < count; i++, bit++) {
        if (bit / 8 >= bytes.length) {
          throw new IndexOutOfBoundsException("message too short");
        }
        value = (value << 1) | ((bytes[bit / 8] >> (7 - bit % 8)) & 1);
      }
      return value;
    }
  }
}
