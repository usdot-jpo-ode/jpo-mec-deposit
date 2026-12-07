package us.dot.its.jpo.ode.mec.deposit.provider;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Which API providers this deployment publishes to, the MQTT settings specific to the
 * deployment, and settings the API doesn't have.
 */
@Data
@Configuration
@ConfigurationProperties(prefix = "mec-deposit.mqtt")
public class MqttProvidersProperties {
  private List<String> providers = new ArrayList<>();
  private String clientIdPrefix = "jpo-mec-deposit";
  private int qos = 0;
  private int publishRate = 100;
  private int circuitBreakerFailureThreshold = 10;
  /** Number of geohash characters that replace {@code @} in a topic. */
  private int geohashPrecision = 7;
  /**
   * Publish topics by provider key, then message type (e.g. {@code MAP}). Used for message types
   * the API lists no publish topic for.
   */
  private Map<String, Map<String, String>> topics = new HashMap<>();
}
