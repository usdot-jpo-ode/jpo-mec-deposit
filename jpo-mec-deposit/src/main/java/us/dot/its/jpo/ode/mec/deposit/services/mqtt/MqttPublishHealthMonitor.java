package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Exits the process when recent MQTT publish failures outnumber successes.
 */
@Slf4j
@Component
public class MqttPublishHealthMonitor {
  private final boolean enabled;
  private final long windowMillis;
  private final int minSamples;
  private final ApplicationTerminator terminator;
  private final LongSupplier clock;
  private final Deque<Outcome> outcomes = new ArrayDeque<>();
  private final AtomicBoolean exiting = new AtomicBoolean(false);

  /**
   * Creates a monitor from configuration.
   *
   * @param properties health window settings
   * @param terminator process exit hook
   */
  @Autowired
  public MqttPublishHealthMonitor(MqttPublishHealthProperties properties,
      ApplicationTerminator terminator) {
    this(properties, terminator, System::currentTimeMillis);
  }

  /**
   * Creates a monitor with an explicit clock. Used by tests.
   *
   * @param properties health window settings
   * @param terminator process exit hook
   * @param clock millisecond clock
   */
  MqttPublishHealthMonitor(MqttPublishHealthProperties properties, ApplicationTerminator terminator,
      LongSupplier clock) {
    this.enabled = properties.isEnabled() && properties.getWindowSeconds() > 0
        && properties.getMinSamples() > 0;
    this.windowMillis = Math.max(properties.getWindowSeconds(), 0) * 1000L;
    this.minSamples = Math.max(properties.getMinSamples(), 0);
    this.terminator = terminator;
    this.clock = clock;
    if (this.enabled) {
      log.info(
          "MQTT publish health monitor enabled: exit when failures exceed successes "
              + "in {}s after at least {} samples",
          properties.getWindowSeconds(), properties.getMinSamples());
    }
  }

  /**
   * Records one broker publish that was sent.
   */
  public void recordSuccess() {
    record(true);
  }

  /**
   * Records one broker publish that threw.
   */
  public void recordFailure() {
    record(false);
  }

  private void record(boolean success) {
    if (!enabled || exiting.get()) {
      return;
    }
    synchronized (outcomes) {
      long now = clock.getAsLong();
      outcomes.addLast(new Outcome(now, success));
      long cutoff = now - windowMillis;
      while (!outcomes.isEmpty() && outcomes.peekFirst().atMillis < cutoff) {
        outcomes.removeFirst();
      }
      int successes = 0;
      int failures = 0;
      for (Outcome outcome : outcomes) {
        if (outcome.success) {
          successes++;
        } else {
          failures++;
        }
      }
      if (successes + failures < minSamples || failures <= successes) {
        return;
      }
      if (!exiting.compareAndSet(false, true)) {
        return;
      }
      log.error(
          "MQTT publish failures ({}) exceeded successes ({}) in the last {} seconds. "
              + "Exiting so the container can restart.",
          failures, successes, windowMillis / 1000L);
    }
    terminator.exit(1);
  }

  private static final class Outcome {
    private final long atMillis;
    private final boolean success;

    private Outcome(long atMillis, boolean success) {
      this.atMillis = atMillis;
      this.success = success;
    }
  }
}
