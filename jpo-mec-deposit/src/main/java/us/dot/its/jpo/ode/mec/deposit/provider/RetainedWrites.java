package us.dot.its.jpo.ode.mec.deposit.provider;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.lang.Nullable;

/** Serializes retained writes and retries so an old retry cannot overtake a replacement. */
final class RetainedWrites {
  private static final Duration WINDOW = Duration.ofMinutes(5);
  private static final int CAPACITY = 4096;
  private final Map<String, Write> pending = new LinkedHashMap<>();
  private final Clock clock;
  private final Sender sender;
  private final Runnable discarded;

  interface Sender {
    void send(String topic, byte[] payload, int qos, @Nullable Long expiry);
  }

  private static final class Write {
    private final byte[] payload;
    private final int qos;
    private final Instant queued;
    @Nullable
    private final Long expiry;

    private Write(byte[] payload, int qos, Instant queued, @Nullable Long expiry) {
      this.payload = payload.clone();
      this.qos = qos;
      this.queued = queued;
      this.expiry = expiry;
    }
  }

  RetainedWrites(Clock clock, Sender sender, Runnable discarded) {
    this.clock = clock;
    this.sender = sender;
    this.discarded = discarded;
  }

  synchronized void publish(String topic, byte[] payload, int qos, @Nullable Long expiry) {
    pending.remove(topic);
    try {
      sender.send(topic, payload, qos, expiry);
    } catch (MessageNotSentException e) {
      if (pending.size() == CAPACITY) {
        discarded.run();
      } else {
        pending.put(topic, new Write(payload, qos, clock.instant(), expiry));
      }
      throw e;
    }
  }

  synchronized void retry() {
    boolean throttled = false;
    boolean blocked = false;
    var entries = pending.entrySet().iterator();
    while (entries.hasNext()) {
      var entry = entries.next();
      Write write = entry.getValue();
      Duration age = Duration.between(write.queued, clock.instant());
      Long expiry = remaining(write.expiry, age);
      if (age.compareTo(WINDOW) >= 0 || (expiry != null && expiry <= 0)) {
        entries.remove();
        discarded.run();
      } else if (!blocked && (!throttled || write.payload.length == 0)) {
        String failure = attempt(entry.getKey(), write, expiry);
        if (failure == null) {
          entries.remove();
        } else {
          throttled = "rate_limit".equals(failure);
          blocked = !throttled && !"error".equals(failure);
        }
      }
    }
  }

  private @Nullable String attempt(String topic, Write write, @Nullable Long expiry) {
    try {
      sender.send(topic, write.payload, write.qos, expiry);
      return null;
    } catch (MessageNotSentException e) {
      return e.getMessage();
    }
  }

  private static @Nullable Long remaining(@Nullable Long expiry, Duration age) {
    if (expiry == null || age.isNegative()) {
      return expiry;
    }
    return expiry - age.toSeconds() - (age.getNano() == 0 ? 0 : 1);
  }
}
