package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Controls when a stretch of MQTT publish failures should stop the process.
 */
@Configuration
@ConfigurationProperties(prefix = "mec-deposit.mqtt-publish-health")
@Data
public class MqttPublishHealthProperties {
  /**
   * When true, exit if publish failures exceed successes inside the window.
   */
  private boolean enabled = true;

  /**
   * Sliding window used to compare recent publish outcomes.
   */
  private int windowSeconds = 60;

  /**
   * Minimum outcomes in the window before the failure rate can stop the process.
   */
  private int minSamples = 10;
}
