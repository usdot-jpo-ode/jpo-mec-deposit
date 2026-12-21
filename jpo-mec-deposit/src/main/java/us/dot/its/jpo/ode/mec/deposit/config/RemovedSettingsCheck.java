package us.dot.its.jpo.ode.mec.deposit.config;

import jakarta.annotation.PostConstruct;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

/**
 * Logs an error for each environment variable that 3.0.0 removed and is still set.
 */
@Slf4j
@Component("removedSettingsCheck")
@RequiredArgsConstructor
public class RemovedSettingsCheck {
  static final List<String> REMOVED = List.of("ETX_ENABLED", "ETX_MQTT_BROKER_URI",
      "ETX_MQTT_BROKER_TYPE", "ETX_MQTT_MULTI_BROKER_ENABLED", "ETX_MQTT_MULTI_BROKER_TARGETS",
      "ETX_MQTT_USE_TLS", "ETX_MQTT_USE_REGISTRATION", "NMI_MQTT_ENABLED", "NMI_MQTT_BROKER_URI",
      "NMI_MQTT_CLIENT_ID", "NMI_MQTT_QOS", "NMI_MQTT_PUBLISH_RATE", "NMI_MQTT_PRECISION",
      "NMI_MQTT_CIRCUIT_BREAKER_FAILURE_THRESHOLD", "AV_MQTT_ENABLED", "AV_MQTT_BROKER_URI",
      "AV_MQTT_CLIENT_ID", "AV_MQTT_QOS", "AV_MQTT_PUBLISH_RATE", "AV_MQTT_PRECISION",
      "AV_MQTT_CIRCUIT_BREAKER_FAILURE_THRESHOLD");

  private final Environment environment;

  /** Checks the environment. */
  @PostConstruct
  public void check() {
    List<String> set = REMOVED.stream()
        .filter(name -> StringUtils.hasText(environment.getProperty(name))).toList();
    if (!set.isEmpty()) {
      log.error("These environment variables were removed in 3.0.0 and are ignored: {}. List the"
          + " providers to publish to in MQTT_PROVIDERS instead; see docs/Release_notes.md", set);
    }
  }
}
