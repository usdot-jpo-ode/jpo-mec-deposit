package us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.integration.annotation.ServiceActivator;
import org.springframework.lang.Nullable;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;
import us.dot.its.jpo.ode.mec.deposit.etx.EtxUtil;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerApiProperties;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.EtxMqttClientInfo;
import us.dot.its.jpo.ode.mec.deposit.models.etx.partner.RegistrationConfiguration;
import us.dot.its.jpo.ode.mec.deposit.utils.DateJsonMapper;

/**
 * Service for handling MQTT subscription messages and client information updates.
 */
@Slf4j
@Service
public class EtxMqttSubscriptionService {
  protected final ObjectMapper mapper;
  private final String configPath;
  private EtxMqttPublishService etxMqttPublishService;
  private final AtomicBoolean sessionIdErrorLogged = new AtomicBoolean(false);

  /**
   * Constructor for EtxMqttSubscriptionService.
   *
   * @param partnerApi Properties containing configuration paths
   */
  public EtxMqttSubscriptionService(PartnerApiProperties partnerApi) {
    this.configPath = partnerApi.getCertificatePath() + "/config.json";
    this.mapper = DateJsonMapper.getInstance();
  }

  /**
   * Optional: injected when ETX is enabled so the publish service session ID cache is updated
   * immediately when a ClientInfo message arrives rather than waiting for the next disk read.
   */
  @Autowired(required = false)
  public void setEtxMqttPublishService(@Nullable EtxMqttPublishService etxMqttPublishService) {
    this.etxMqttPublishService = etxMqttPublishService;
  }

  @PostConstruct
  public void init() {
    log.info("EtxMqttSubscriptionService initialized");
  }

  /**
   * Handles incoming MQTT messages from subscribed topics.
   *
   * @param message The received MQTT message
   */
  @ServiceActivator(inputChannel = "mqttInputChannel")
  public void handleMessage(Message<?> message) {
    try {
      String topic = (String) message.getHeaders().get("mqtt_receivedTopic");
      String payload = message.getPayload().toString();

      log.info("Received message from topic {}", topic);
      log.debug("Message payload: {}", payload);
      log.debug("Message headers: {}", message.getHeaders());

      if ("vzimp/1/ClientInfo".equals(topic)) {
        try {
          EtxMqttClientInfo clientInfo = mapper.readValue(payload, EtxMqttClientInfo.class);
          handleClientInfo(clientInfo);
        } catch (JsonProcessingException e) {
          logSessionIdErrorOnce("Failed to parse client info payload: " + payload, e);
        }
      } else {
        log.warn("Unhandled topic: {}", topic);
      }
    } catch (Exception e) {
      log.error("Error processing message: {}", message, e);
    }
  }

  private void handleClientInfo(EtxMqttClientInfo payload) {
    if (payload == null || payload.getSessionId() == null) {
      logSessionIdErrorOnce("ClientInfo message did not contain a sessionID: " + payload, null);
      return;
    }
    if (etxMqttPublishService != null) {
      etxMqttPublishService.notifySessionId(payload);
    }
    try {
      log.info("Processing client info: {}", payload);
      RegistrationConfiguration configData = EtxUtil.readConfigFile(configPath);
      if (configData == null) {
        log.error("Failed to persist Verizon ETX session ID; could not read {}", configPath);
        return;
      }
      configData.setEtxSessionID(payload);
      String outputPath =
          configData.getConfigFilePath() != null ? configData.getConfigFilePath() : configPath;
      EtxUtil.writeToFile(outputPath, mapper.writeValueAsString(configData));
    } catch (Exception e) {
      log.error("Failed to persist client info after caching session ID: {}", payload, e);
    }
  }

  /**
   * ClientInfo is delivered once per subscription, so a bad payload should not be logged again for
   * every later copy of the same failure.
   */
  private void logSessionIdErrorOnce(String message, Exception error) {
    if (sessionIdErrorLogged.compareAndSet(false, true)) {
      if (error == null) {
        log.error(message);
      } else {
        log.error(message, error);
      }
    }
  }
}
