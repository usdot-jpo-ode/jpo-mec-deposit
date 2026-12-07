package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class MqttPublishHealthMonitorTest {

  @Mock
  private ApplicationTerminator terminator;

  @Test
  void exitsWhenFailuresExceedSuccessesInWindow() {
    MqttPublishHealthProperties properties = properties(true, 60, 4);
    MqttPublishHealthMonitor monitor =
        new MqttPublishHealthMonitor(properties, terminator, () -> 1_000L);

    monitor.recordSuccess();
    monitor.recordFailure();
    monitor.recordFailure();
    monitor.recordFailure();

    verify(terminator).exit(1);
  }

  @Test
  void doesNotExitBeforeMinSamples() {
    MqttPublishHealthProperties properties = properties(true, 60, 10);
    MqttPublishHealthMonitor monitor =
        new MqttPublishHealthMonitor(properties, terminator, () -> 1_000L);

    monitor.recordFailure();
    monitor.recordFailure();

    verify(terminator, never()).exit(1);
  }

  @Test
  void doesNotExitWhenSuccessesKeepUp() {
    MqttPublishHealthProperties properties = properties(true, 60, 4);
    MqttPublishHealthMonitor monitor =
        new MqttPublishHealthMonitor(properties, terminator, () -> 1_000L);

    monitor.recordSuccess();
    monitor.recordSuccess();
    monitor.recordFailure();
    monitor.recordFailure();

    verify(terminator, never()).exit(1);
  }

  @Test
  void dropsOutcomesOutsideTheWindow() {
    MqttPublishHealthProperties properties = properties(true, 60, 4);
    AtomicLong now = new AtomicLong(0L);
    MqttPublishHealthMonitor monitor =
        new MqttPublishHealthMonitor(properties, terminator, now::get);

    monitor.recordFailure();
    monitor.recordFailure();
    monitor.recordFailure();
    now.set(61_000L);
    monitor.recordSuccess();

    verify(terminator, never()).exit(1);
  }

  @Test
  void exitsOnlyOnce() {
    MqttPublishHealthProperties properties = properties(true, 60, 1);
    AtomicInteger exits = new AtomicInteger();
    ApplicationTerminator countingTerminator = statusCode -> exits.incrementAndGet();
    MqttPublishHealthMonitor monitor =
        new MqttPublishHealthMonitor(properties, countingTerminator, () -> 1_000L);

    monitor.recordFailure();
    monitor.recordFailure();

    assertEquals(1, exits.get());
  }

  @Test
  void disabledMonitorDoesNotExit() {
    MqttPublishHealthProperties properties = properties(false, 60, 1);
    MqttPublishHealthMonitor monitor =
        new MqttPublishHealthMonitor(properties, terminator, () -> 1_000L);

    monitor.recordFailure();

    verify(terminator, never()).exit(1);
  }

  private static MqttPublishHealthProperties properties(boolean enabled, int windowSeconds,
      int minSamples) {
    MqttPublishHealthProperties properties = new MqttPublishHealthProperties();
    properties.setEnabled(enabled);
    properties.setWindowSeconds(windowSeconds);
    properties.setMinSamples(minSamples);
    return properties;
  }
}
