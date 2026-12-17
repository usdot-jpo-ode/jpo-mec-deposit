package us.dot.its.jpo.ode.mec.deposit.services.base;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.lang.Nullable;
import us.dot.its.jpo.asn.j2735.r2024.Common.Position3D;
import us.dot.its.jpo.ode.mec.deposit.MecDepositProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.EtxProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.mqtt.EtxMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxDepositorType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.MqttFanoutPublishResult;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTarget;
import us.dot.its.jpo.ode.mec.deposit.services.etx.EtxRegistrationRefreshService;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxMqttPublishService;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.MqttFanoutException;
import us.dot.its.jpo.ode.mec.deposit.utils.PositionConversionUtil;

/**
 * Abstract base class for MQTT depositors. Extends {@link AbstractDepositor} to provide common MQTT
 * deposit functionality.
 */
@Slf4j
public abstract class AbstractMqttDepositor extends AbstractDepositor {
  @Nullable
  protected final EtxMqttPublishService mqttService;
  protected final EtxMqttProperties mqttProperties;

  @Autowired(required = false)
  protected EtxRegistrationRefreshService refreshService;

  protected AbstractMqttDepositor(MecDepositProperties mecDepositProperties,
      EtxProperties etxProperties, EtxMqttProperties mqttProperties, EtxMessageType messageType,
      @Nullable EtxMqttPublishService mqttService, MeterRegistry registry,
      KafkaTemplate<String, String> kafkaTemplate) {
    super(mecDepositProperties, etxProperties, messageType, registry, "mec-deposit.etx.mqtt",
        kafkaTemplate);
    this.mqttService = mqttService;
    this.mqttProperties = mqttProperties;
  }

  @Override
  protected EtxDepositorType getDepositorType() {
    return EtxDepositorType.MQTT;
  }

  /**
   * Overrides the parent's error handling to also record failures with the refresh service.
   *
   * @param e The exception that occurred
   * @param topics The topics that were attempted
   * @param odeReceivedAtMillis The timestamp when the message was received
   * @param asn1Hex The ASN.1 hex string
   */
  @Override
  protected void handleProcessingError(Exception e, Set<String> topics, long odeReceivedAtMillis,
      String asn1Hex) {
    if (e instanceof MqttFanoutException fanoutException) {
      if (refreshService != null && "ETX".equalsIgnoreCase(fanoutException.getProvider())) {
        refreshService.recordFailure();
      }
      topics = fanoutException.getTopics();
    }
    super.handleProcessingError(e, topics, odeReceivedAtMillis, asn1Hex);
  }

  /**
   * Reports the outcome of publishing a message: a success if it was sent to at least one provider.
   * Only ETX outcomes affect registration recovery. Throttling is local to the publisher.
   */
  protected void handleResult(MqttFanoutPublishResult result, String odeReceivedAt,
      LocalDateTime depositedAt, String asn1Hex, EtxMessageType type) {
    if (refreshService != null) {
      if (result.mqttBrokerTargets().contains("ETX")) {
        refreshService.recordSuccess();
      } else if (result.failures().containsKey("ETX")
          && !"rate_limit".equals(result.failures().get("ETX"))) {
        refreshService.recordFailure();
      }
    }
    if (!result.mqttBrokerTargets().isEmpty()) {
      handleProcessingSuccess(result.topics(), odeReceivedAt, depositedAt, asn1Hex,
          result.mqttBrokerTargets(), type);
      return;
    }
    if (result.failures().isEmpty()) {
      // No provider has a topic for it, or none retains the TIM it clears: skipped, not failed.
      log.debug("{} not sent: no provider publishes it", type);
      return;
    }
    String reasons = result.failures().entrySet().stream()
        .map(failure -> failure.getKey() + " " + failure.getValue())
        .collect(Collectors.joining(", "));
    publishFailure("Not sent: " + reasons,
        result.topics(), Instant.parse(odeReceivedAt).toEpochMilli(), asn1Hex, type);
  }

  protected static MessageTarget targetAt(@Nullable Position3D refPoint) {
    return refPoint == null ? MessageTarget.UNKNOWN
        : MessageTarget.at(PositionConversionUtil.convertRefPointToLat(refPoint),
            PositionConversionUtil.convertRefPointToLon(refPoint));
  }
}
