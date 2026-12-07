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
import us.dot.its.jpo.asn.j2735.r2024.BasicSafetyMessage.BasicSafetyMessage;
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
 * Depositor for handling BSM messages via multi-broker MQTT fanout.
 */
@Component
@Slf4j
@ConditionalOnAnyMqttBrokerMqttDepositor("bsm")
public class BsmMqttDepositor extends AbstractMqttDepositor {
  private final MultiBrokerPublishService multiBrokerPublishService;

  /**
   * Primary Spring constructor.
   */
  @Autowired
  public BsmMqttDepositor(MecDepositProperties mecDepositProperties, EtxProperties etxProperties,
      EtxMqttProperties mqttProperties, @Nullable EtxMqttPublishService mqttService,
      MeterRegistry registry, MultiBrokerPublishService multiBrokerPublishService,
      KafkaTemplate<String, String> kafkaTemplate) {
    super(mecDepositProperties, etxProperties, mqttProperties, EtxMessageType.BSM, mqttService,
        registry, kafkaTemplate);
    this.multiBrokerPublishService = multiBrokerPublishService;
  }

  /**
   * Backward-compatible constructor used by unit tests.
   */
  public BsmMqttDepositor(MecDepositProperties mecDepositProperties, EtxProperties etxProperties,
      EtxMqttProperties mqttProperties, EtxMqttPublishService mqttService, MeterRegistry registry,
      KafkaTemplate<String, String> kafkaTemplate) {
    this(mecDepositProperties, etxProperties, mqttProperties, mqttService, registry,
        new MultiBrokerPublishService(
            List.of(new EtxBrokerPublisher(mqttService, mqttProperties)), registry),
        kafkaTemplate);
  }

  /**
   * Listens for BSM messages from Kafka and deposits them to appropriate MQTT topics.
   *
   * @param message The BSM message from Kafka in JSON format
   */
  @KafkaListener(topics = "${mec-deposit.etx.mqtt-brokers.etx.depositors.bsm.mqtt.kafka-topic}",
      groupId = "${spring.kafka.consumer.group-id}-bsm-mqtt-depositor",
      concurrency = "${spring.kafka.listener.concurrency:1}",
      containerFactory = "kafkaListenerContainerFactory")
  public void bsmDepositListener(String message) {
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
      BasicSafetyMessage bsm = (BasicSafetyMessage) msg.getPayload().getData().getValue();
      double latitude = PositionConversionUtil.convertJ2735LatToLat(bsm.getCoreData().getLat());
      double longitude = PositionConversionUtil.convertJ2735LonToLon(bsm.getCoreData().getLong_());
      LocalDateTime depositedAt = LocalDateTime.now(ZoneOffset.UTC);
      Supplier<Set<String>> etxTopics = () -> Set.of(EtxMqttTopicBuilder.buildRegionalTopic(
          messageType, latitude, longitude, mqttProperties.getPrecision(),
          mqttProperties.getVendor(), mqttProperties.getMessageFormat(),
          etxProperties.getClientType(), etxProperties.getClientSubType()));
      MqttFanoutPublishResult fanout = multiBrokerPublishService.publish(
          new DepositMessage(messageType, rawMessageBytes, depositedAt.toInstant(ZoneOffset.UTC),
              latitude, longitude, List.of(MessageTarget.at(latitude, longitude,
                  senderId(bsm.getCoreData().getId()))),
              etxTopics),
          provider -> etxProperties.isMqttDepositorEnabled(provider, "bsm"), false);

      handleProcessingSuccess(fanout.topics(), odeReceivedAt, depositedAt, asn1Hex,
          fanout.mqttBrokerTargets());
    } catch (Exception e) {
      handleProcessingError(e, null,
          odeReceivedAt != null ? Instant.parse(odeReceivedAt).toEpochMilli() : 0, asn1Hex);
    }
  }
}
