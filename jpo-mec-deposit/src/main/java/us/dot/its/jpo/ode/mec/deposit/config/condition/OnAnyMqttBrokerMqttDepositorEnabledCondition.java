package us.dot.its.jpo.ode.mec.deposit.config.condition;

import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;

/**
 * Matches when any provider profile under {@code mec-deposit.etx.mqtt-brokers}, or the default
 * profile, enables the given MQTT depositor. Every configured profile counts, not a fixed list of
 * providers. Doesn't require ETX, so deployments without it still load the depositors.
 */
public class OnAnyMqttBrokerMqttDepositorEnabledCondition implements Condition {

  // The legacy etx prefix groups local depositor switches for all providers.
  // Broker addresses and credentials are loaded separately from the API.
  private static final String BROKERS = "mec-deposit.etx.mqtt-brokers";
  private static final String PREFIX = BROKERS + ".";
  private static final String DEFAULT_PROFILE = "default";

  @Override
  public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
    Map<String, Object> attrs =
        metadata.getAnnotationAttributes(ConditionalOnAnyMqttBrokerMqttDepositor.class.getName());
    if (attrs == null) {
      return false;
    }
    String depositor = (String) attrs.get("value");
    if (depositor == null || depositor.isBlank()) {
      return false;
    }
    Environment env = context.getEnvironment();
    String path = "depositors." + depositor + ".mqtt.enabled";
    return profiles(env).stream()
        .anyMatch(broker -> brokerDepositorEnabled(env, broker, depositor, path));
  }

  /** The default profile and every provider profile configured under {@link #BROKERS}. */
  static Set<String> profiles(Environment env) {
    Set<String> profiles = new LinkedHashSet<>();
    profiles.add(DEFAULT_PROFILE);
    Binder.get(env).bind(BROKERS, Bindable.mapOf(String.class, Object.class))
        .ifBound(brokers -> profiles.addAll(brokers.keySet()));
    return profiles;
  }

  private static boolean brokerDepositorEnabled(Environment env, String broker, String depositor,
      String path) {
    String value = env.getProperty(PREFIX + broker + "." + path);
    if (!isBlank(value)) {
      return truthy(value);
    }
    return truthy(env.getProperty(sharedDepositorEnvKey(depositor)));
  }

  private static String sharedDepositorEnvKey(String depositor) {
    return "ETX_DEPOSITORS_" + depositor.toUpperCase() + "_MQTT_ENABLED";
  }

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }

  private static boolean truthy(String value) {
    if (value == null) {
      return false;
    }
    String v = value.trim();
    return Boolean.parseBoolean(v) || "true".equalsIgnoreCase(v) || "yes".equalsIgnoreCase(v) || "1".equals(v);
  }
}
