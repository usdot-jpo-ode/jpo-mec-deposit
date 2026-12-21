package us.dot.its.jpo.ode.mec.deposit.models.provider;

import java.util.Map;
import org.springframework.lang.Nullable;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTopicsResponse.MessageTopic;

/**
 * A provider's settings as loaded at startup. Generic providers use the supplied broker
 * URI and topics. Only ETX obtains its connection and topics separately.
 *
 * @param key provider key, e.g. {@code av}
 * @param brokerUri Paho server URI; null for ETX, whose URI comes from its connection endpoint
 * @param username MQTT username; null for anonymous brokers
 * @param password MQTT password; null for anonymous brokers
 * @param publishTopics publish settings by message type (e.g. {@code MAP}); empty for ETX
 * @param mqttVersion {@code V3_1_1} or {@code V5}; null if the API doesn't serve it
 */
public record LoadedProvider(String key, @Nullable String brokerUri, @Nullable String username,
    @Nullable String password, Map<String, MessageTopic> publishTopics,
    @Nullable String mqttVersion) {

  /** A provider without an MQTT version from the API. */
  public LoadedProvider(String key, @Nullable String brokerUri, @Nullable String username,
      @Nullable String password, Map<String, MessageTopic> publishTopics) {
    this(key, brokerUri, username, password, publishTopics, null);
  }

  /** Key of the ETX provider, which has its own connection and topic handling. */
  public static final String ETX = "etx";

  public boolean isEtx() {
    return ETX.equals(key);
  }

  /** Omits the credentials. */
  @Override
  public String toString() {
    return "LoadedProvider[key=" + key + ", brokerUri=" + brokerUri + ", mqttVersion="
        + mqttVersion + ", publishTopics=" + publishTopics.keySet() + "]";
  }
}
