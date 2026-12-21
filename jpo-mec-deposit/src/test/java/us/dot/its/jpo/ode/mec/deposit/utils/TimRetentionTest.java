package us.dot.its.jpo.ode.mec.deposit.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.time.Instant;
import org.junit.jupiter.api.Test;
import us.dot.its.jpo.asn.j2735.r2024.Common.DYear;
import us.dot.its.jpo.asn.j2735.r2024.Common.MinuteOfTheYear;
import us.dot.its.jpo.asn.j2735.r2024.TravelerInformation.MinutesDuration;
import us.dot.its.jpo.asn.j2735.r2024.TravelerInformation.TravelerDataFrame;
import us.dot.its.jpo.asn.j2735.r2024.TravelerInformation.TravelerDataFrameList;
import us.dot.its.jpo.asn.j2735.r2024.TravelerInformation.TravelerInformation;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.Retention;

class TimRetentionTest {
  /** 2026-03-01T00:00Z: minute 84960 of 2026. */
  private static final Instant NOW = Instant.parse("2026-03-01T00:00:00Z");
  private static final long NOW_MINUTE = 84_960;

  private static TravelerDataFrame frame(Long year, long startMinute, long durationMinutes) {
    TravelerDataFrame frame = new TravelerDataFrame();
    if (year != null) {
      frame.setStartYear(new DYear(year));
    }
    frame.setStartTime(new MinuteOfTheYear(startMinute));
    frame.setDurationTime(new MinutesDuration(durationMinutes));
    return frame;
  }

  private static TravelerInformation tim(TravelerDataFrame... frames) {
    TravelerDataFrameList list = new TravelerDataFrameList();
    for (TravelerDataFrame frame : frames) {
      list.add(frame);
    }
    TravelerInformation tim = new TravelerInformation();
    tim.setDataFrames(list);
    return tim;
  }

  @Test
  void retainedUntilTheLastFrameEnds() {
    Retention retention = TimRetention.of(
        tim(frame(2026L, NOW_MINUTE - 10, 30), frame(2026L, NOW_MINUTE, 60)), NOW);
    assertEquals(Retention.retain(3600L), retention);
  }

  @Test
  void yearIsInferredWhenMissing() {
    assertEquals(Retention.retain(1200L), TimRetention.of(tim(frame(null, NOW_MINUTE, 20)), NOW));
    // Started on 31 December, received in March: last year, so ended long ago.
    long lateDecember = 525_000;
    assertEquals(Retention.cancel("expired"),
        TimRetention.of(tim(frame(null, lateDecember, 60)), NOW));
  }

  @Test
  void indefiniteOrUnknownStartIsRetainedWithoutKnownEnd() {
    assertEquals(Retention.retain(null),
        TimRetention.of(tim(frame(2026L, NOW_MINUTE, 32_000)), NOW));
    assertEquals(Retention.retain(600L),
        TimRetention.of(tim(frame(null, TimRetention.UNKNOWN_MINUTE, 10)), NOW));
    assertEquals(Retention.retain(null), TimRetention.of(null, NOW));
  }

  @Test
  void zeroDurationCancels() {
    assertEquals(Retention.cancel("cancelled"),
        TimRetention.of(tim(frame(2026L, NOW_MINUTE, 0), frame(2026L, NOW_MINUTE, 0)), NOW));
    // A frame with time left keeps it retained.
    assertEquals(Retention.retain(300L),
        TimRetention.of(tim(frame(2026L, NOW_MINUTE, 0), frame(2026L, NOW_MINUTE, 5)), NOW));
  }

  @Test
  void endedTimIsTreatedAsCancelled() {
    assertEquals(Retention.cancel("expired"),
        TimRetention.of(tim(frame(2026L, NOW_MINUTE - 60, 30)), NOW));
  }

  @Test
  void expiryIsCappedAndAtLeastOneSecond() {
    assertEquals(600L, Retention.retain(3600L).expirySeconds(600L));
    assertEquals(600L, Retention.retain(null).expirySeconds(600L));
    assertEquals(30L, Retention.retain(30L).expirySeconds(600L));
    assertEquals(1L, Retention.retain(0L).expirySeconds(600L));
  }

  @Test
  void withoutATopicLimitTheExpiryIsTheTimeLeft() {
    assertEquals(3600L, Retention.retain(3600L).expirySeconds(null));
    assertNull(Retention.retain(null).expirySeconds(null));
  }
}
