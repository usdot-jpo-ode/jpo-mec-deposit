package us.dot.its.jpo.ode.mec.deposit.utils;

import java.time.Duration;
import java.time.Instant;
import java.time.Year;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import org.springframework.lang.Nullable;
import us.dot.its.jpo.asn.j2735.r2024.TravelerInformation.TravelerDataFrame;
import us.dot.its.jpo.asn.j2735.r2024.TravelerInformation.TravelerInformation;
import us.dot.its.jpo.asn.runtime.types.Asn1Integer;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.Retention;

/**
 * How long a TIM stays relevant, for retaining it: until its last data frame ends.
 *
 * <ul>
 * <li>A TIM whose data frames all have a {@code durationTime} of 0 is a cancellation.</li>
 * <li>A TIM whose data frames have all ended is treated the same way.</li>
 * <li>A {@code durationTime} of 32000 means indefinite.</li>
 * </ul>
 */
public final class TimRetention {
  /** {@code durationTime} meaning the message doesn't end. */
  static final long INDEFINITE_MINUTES = 32_000;
  /** {@code startTime} meaning the start is unknown. */
  static final long UNKNOWN_MINUTE = 527_040;
  private static final Duration HALF_YEAR = Duration.ofDays(183);

  private TimRetention() {}

  /** The retention for a TIM received at {@code now}. */
  public static Retention of(@Nullable TravelerInformation tim, Instant now) {
    if (tim == null || tim.getDataFrames() == null || tim.getDataFrames().isEmpty()) {
      return Retention.retain(null);
    }
    boolean allCancelled = true;
    Long latestEndSeconds = null;
    for (TravelerDataFrame frame : tim.getDataFrames()) {
      Long minutes = value(frame.getDurationTime());
      if (minutes != null && minutes == 0) {
        continue;
      }
      allCancelled = false;
      if (minutes == null || minutes >= INDEFINITE_MINUTES) {
        return Retention.retain(null);
      }
      Instant end = start(frame, now).plus(Duration.ofMinutes(minutes));
      long secondsLeft = Duration.between(now, end).toSeconds();
      latestEndSeconds =
          latestEndSeconds == null ? secondsLeft : Math.max(latestEndSeconds, secondsLeft);
    }
    if (allCancelled) {
      return Retention.cancel("cancelled");
    }
    return latestEndSeconds <= 0 ? Retention.cancel("expired") : Retention.retain(latestEndSeconds);
  }

  /**
   * When the frame starts: its {@code startYear}, or else the year that puts the start nearest to
   * now, plus its {@code startTime} in minutes. Now, if the start is unknown.
   */
  private static Instant start(TravelerDataFrame frame, Instant now) {
    Long minuteOfYear = value(frame.getStartTime());
    if (minuteOfYear == null || minuteOfYear >= UNKNOWN_MINUTE) {
      return now;
    }
    Long year = value(frame.getStartYear());
    if (year != null && year > 0) {
      return startOfYear(year.intValue()).plus(Duration.ofMinutes(minuteOfYear));
    }
    int thisYear = ZonedDateTime.ofInstant(now, ZoneOffset.UTC).getYear();
    Instant start = startOfYear(thisYear).plus(Duration.ofMinutes(minuteOfYear));
    // A start more than half a year ahead was most likely last year, e.g. a December start
    // received in January.
    return start.isAfter(now.plus(HALF_YEAR))
        ? startOfYear(thisYear - 1).plus(Duration.ofMinutes(minuteOfYear))
        : start;
  }

  private static Instant startOfYear(int year) {
    return Year.of(year).atDay(1).atStartOfDay(ZoneOffset.UTC).toInstant();
  }

  private static Long value(@Nullable Asn1Integer integer) {
    return integer == null ? null : integer.getValue();
  }
}
