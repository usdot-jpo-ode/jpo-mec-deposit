package us.dot.its.jpo.ode.mec.deposit.provider;

import java.util.ArrayList;
import java.util.List;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Which API providers this deployment publishes to, and the MQTT settings specific to the
 * deployment. Everything else about a provider comes from the API.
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
}
