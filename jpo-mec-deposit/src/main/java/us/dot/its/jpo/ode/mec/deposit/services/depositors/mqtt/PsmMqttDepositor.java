package us.dot.its.jpo.ode.mec.deposit.services.depositors.mqtt;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.bouncycastle.util.encoders.Hex;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Component;
import us.dot.its.jpo.asn.j2735.r2024.Common.Position3D;
import us.dot.its.jpo.asn.j2735.r2024.PersonalSafetyMessage.PersonalSafetyMessage;
import us.dot.its.jpo.ode.mec.deposit.MecDepositProperties;
import us.dot.its.jpo.ode.mec.deposit.config.condition.ConditionalOnAnyMqttBrokerMqttDepositor;
import us.dot.its.jpo.ode.mec.deposit.etx.EtxProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.mqtt.EtxMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.MqttFanoutPublishResult;
import us.dot.its.jpo.ode.mec.deposit.provider.MessageTarget;
import us.dot.its.jpo.ode.mec.deposit.services.base.AbstractMqttDepositor;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxBrokerPublisher;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxMqttPublishService;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.DepositMessage;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.MultiBrokerPublishService;
import us.dot.its.jpo.ode.mec.deposit.utils.PositionConversionUtil;
import us.dot.its.jpo.ode.mec.deposit.utils.mqtt.EtxMqttTopicBuilder;
import us.dot.its.jpo.ode.model.OdeMessageFrameData;

/**
 * Depositor for PSM (Personal Safety Message) via multi-broker MQTT fanout.
 */
@Component
@Slf4j
@ConditionalOnAnyMqttBrokerMqttDepositor("psm")
public class PsmMqttDepositor extends AbstractMqttDepositor {
  private final MultiBrokerPublishService multiBrokerPublishService;

  /**
   * Primary Spring constructor.
   */
  @Autowired
  public PsmMqttDepositor(MecDepositProperties mecDepositProperties, EtxProperties etxProperties,
      EtxMqttProperties mqttProperties, @Nullable EtxMqttPublishService mqttService,
      MeterRegistry registry, MultiBrokerPublishService multiBrokerPublishService,
      KafkaTemplate<String, String> kafkaTemplate) {
    super(mecDepositProperties, etxProperties, mqttProperties, EtxMessageType.PSM, mqttService,
        registry, kafkaTemplate);
    this.multiBrokerPublishService = multiBrokerPublishService;
  }

  /**
   * Backward-compatible constructor used by unit tests.
   */
  public PsmMqttDepositor(MecDepositProperties mecDepositProperties, EtxProperties etxProperties,
      EtxMqttProperties mqttProperties, EtxMqttPublishService mqttService, MeterRegistry registry,
      KafkaTemplate<String, String> kafkaTemplate) {
    this(mecDepositProperties, etxProperties, mqttProperties, mqttService, registry,
        new MultiBrokerPublishService(
            List.of(new EtxBrokerPublisher(mqttService, mqttProperties)), registry),
        kafkaTemplate);
  }

  /**
   * Listens for PSM messages from Kafka and deposits them to MQTT topics.
   *
   * @param message PSM ODE frame JSON
   */
  @KafkaListener(topics = "${mec-deposit.etx.mqtt-brokers.etx.depositors.psm.mqtt.kafka-topic}",
      groupId = "${spring.kafka.consumer.group-id}-psm-mqtt-depositor",
      concurrency = "${spring.kafka.listener.concurrency:1}",
      containerFactory = "kafkaListenerContainerFactory")
  public void psmDepositListener(String message) {
    String odeReceivedAt = null;
    String asn1Hex = "";
    try {
      OdeMessageFrameData msg = mapper.readValue(message, OdeMessageFrameData.class);
      odeReceivedAt = msg.getMetadata().getOdeReceivedAt();
      asn1Hex = msg.getMetadata().getAsn1();

      if (isMessageStale(odeReceivedAt)) {
        return;
      }

      byte[] rawMessageBytes = Hex.decode(asn1Hex);
      PersonalSafetyMessage psm = (PersonalSafetyMessage) msg.getPayload().getData().getValue();
      Position3D position = psm.getPosition();
      if (position == null) {
        log.warn("Skipping PSM with no position");
        return;
      }
      double latitude = PositionConversionUtil.convertRefPointToLat(position);
      double longitude = PositionConversionUtil.convertRefPointToLon(position);
      LocalDateTime depositedAt = LocalDateTime.now(ZoneOffset.UTC);
      Supplier<Set<String>> etxTopics = () -> Set.of(EtxMqttTopicBuilder.buildRegionalTopic(
          messageType, latitude, longitude, mqttProperties.getPrecision(),
          mqttProperties.getVendor(), mqttProperties.getMessageFormat(),
          etxProperties.getClientType(), etxProperties.getClientSubType()));
      MqttFanoutPublishResult fanout = multiBrokerPublishService.publish(
          new DepositMessage(messageType, rawMessageBytes, depositedAt.toInstant(ZoneOffset.UTC),
              latitude, longitude, List.of(MessageTarget.at(latitude, longitude,
                  senderId(psm.getId()))),
              etxTopics),
          provider -> etxProperties.isMqttDepositorEnabled(provider, "psm"), false);

      handleProcessingSuccess(fanout.topics(), odeReceivedAt, depositedAt, asn1Hex,
          fanout.mqttBrokerTargets());
    } catch (Exception e) {
      handleProcessingError(e, null,
          odeReceivedAt != null ? Instant.parse(odeReceivedAt).toEpochMilli() : 0, asn1Hex);
    }
  }
}
