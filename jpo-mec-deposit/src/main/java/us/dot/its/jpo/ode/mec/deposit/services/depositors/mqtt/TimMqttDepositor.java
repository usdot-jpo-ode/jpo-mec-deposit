package us.dot.its.jpo.ode.mec.deposit.services.depositors.mqtt;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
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
import us.dot.its.jpo.asn.j2735.r2024.TravelerInformation.GeographicalPath;
import us.dot.its.jpo.asn.j2735.r2024.TravelerInformation.TravelerDataFrame;
import us.dot.its.jpo.asn.j2735.r2024.TravelerInformation.TravelerDataFrameList;
import us.dot.its.jpo.asn.j2735.r2024.TravelerInformation.TravelerInformation;
import us.dot.its.jpo.ode.mec.deposit.MecDepositProperties;
import us.dot.its.jpo.ode.mec.deposit.config.condition.ConditionalOnAnyMqttBrokerMqttDepositor;
import us.dot.its.jpo.ode.mec.deposit.etx.EtxProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.mqtt.EtxMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerClient;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerTokenManager;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.MqttFanoutPublishResult;
import us.dot.its.jpo.ode.mec.deposit.models.etx.partner.GeofencePreviewResponse;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTarget;
import us.dot.its.jpo.ode.mec.deposit.services.base.AbstractMqttDepositor;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxBrokerPublisher;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxMqttPublishService;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.DepositMessage;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.MultiBrokerPublishService;
import us.dot.its.jpo.ode.mec.deposit.utils.TimRetention;
import us.dot.its.jpo.ode.mec.deposit.utils.mqtt.EtxMqttTopicBuilder;
import us.dot.its.jpo.ode.model.OdeMessageFrameData;

/**
 * Depositor for handling TIM messages via multi-broker MQTT fanout.
 */
@Component
@Slf4j
@ConditionalOnAnyMqttBrokerMqttDepositor("tim")
public class TimMqttDepositor extends AbstractMqttDepositor {
  private final MultiBrokerPublishService multiBrokerPublishService;
  @Nullable
  private final PartnerClient partnerClient;
  @Nullable
  private final PartnerTokenManager tokenManager;

  /**
   * Primary Spring constructor.
   */
  @Autowired
  public TimMqttDepositor(MecDepositProperties mecDepositProperties, EtxProperties etxProperties,
      EtxMqttProperties mqttProperties, @Nullable EtxMqttPublishService mqttService,
      MeterRegistry registry, MultiBrokerPublishService multiBrokerPublishService,
      KafkaTemplate<String, String> kafkaTemplate, @Nullable PartnerClient partnerClient,
      @Nullable PartnerTokenManager tokenManager) {
    super(mecDepositProperties, etxProperties, mqttProperties, EtxMessageType.TIM, mqttService,
        registry, kafkaTemplate);
    this.multiBrokerPublishService = multiBrokerPublishService;
    this.partnerClient = partnerClient;
    this.tokenManager = tokenManager;
  }

  /**
   * Backward-compatible constructor used by unit tests.
   */
  public TimMqttDepositor(MecDepositProperties mecDepositProperties, EtxProperties etxProperties,
      EtxMqttProperties mqttProperties, EtxMqttPublishService mqttService, MeterRegistry registry,
      KafkaTemplate<String, String> kafkaTemplate) {
    this(mecDepositProperties, etxProperties, mqttProperties, mqttService, registry,
        new MultiBrokerPublishService(
            List.of(new EtxBrokerPublisher(mqttService, mqttProperties)), registry),
        kafkaTemplate, null, null);
  }

  /**
   * Listens for TIM messages from Kafka and deposits them to appropriate MQTT topics. Where a
   * provider allows it, the TIM is retained until its last data frame ends. A TIM whose data frames
   * have all ended, or all have a {@code durationTime} of 0, is published without retain and then
   * clears the retained TIM on its topics.
   *
   * @param message The TIM message from Kafka in JSON format
   */
  @KafkaListener(topics = "${mec-deposit.etx.mqtt-brokers.etx.depositors.tim.mqtt.kafka-topic}",
      groupId = "${spring.kafka.consumer.group-id}-tim-mqtt-depositor",
      concurrency = "${spring.kafka.listener.concurrency:1}",
      containerFactory = "kafkaListenerContainerFactory")
  public void timDepositListener(String message) {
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
      var timMsg = (TravelerInformation) msg.getPayload().getData().getValue();
      LocalDateTime depositedAt = LocalDateTime.now(ZoneOffset.UTC);
      TravelerDataFrameList dataFrames = timMsg.getDataFrames();
      List<String> geohashes = previewGeohashes(asn1Hex);
      Supplier<Set<String>> etxTopics = () -> geohashes.isEmpty()
          ? EtxMqttTopicBuilder.getTimTopicList(dataFrames, mqttProperties.getVendor(),
              mqttProperties.getPrecision(), mqttProperties.getMessageFormat(),
              etxProperties.getClientType(), etxProperties.getClientSubType())
          : EtxMqttTopicBuilder.getTimTopicListFromGeohashes(geohashes,
              mqttProperties.getVendor(), mqttProperties.getPrecision(),
              mqttProperties.getMessageFormat(), etxProperties.getClientType(),
              etxProperties.getClientSubType());
      List<MessageTarget> targets = geohashes.isEmpty() ? regionTargets(dataFrames)
          : geohashes.stream().filter(Objects::nonNull).map(MessageTarget::in).toList();
      MqttFanoutPublishResult fanout = multiBrokerPublishService.publish(
          new DepositMessage(messageType, rawMessageBytes, depositedAt.toInstant(ZoneOffset.UTC),
              null, null, targets, etxTopics,
              TimRetention.of(timMsg, depositedAt.toInstant(ZoneOffset.UTC))),
          provider -> etxProperties.isMqttDepositorEnabled(provider, "tim"));

      handleResult(fanout, odeReceivedAt, depositedAt, asn1Hex, messageType);
    } catch (Exception e) {
      handleProcessingError(e, null,
          odeReceivedAt != null ? Instant.parse(odeReceivedAt).toEpochMilli() : 0, asn1Hex);
    }
  }

  /** Geofence preview geohashes, or empty to use the regions in the TIM's data frames. */
  private List<String> previewGeohashes(String asn1Hex) {
    if (!etxProperties.isTimMqttGeofencePreviewEnabled()) {
      return List.of();
    }
    List<String> geohashes = fetchGeofencePreviewGeohashes(asn1Hex);
    if (geohashes.isEmpty()) {
      log.warn("TIM geofence preview enabled but no geohashes returned; falling back to data-frame"
          + " regions");
    }
    return geohashes;
  }

  private static List<MessageTarget> regionTargets(TravelerDataFrameList dataFrames) {
    List<MessageTarget> targets = new ArrayList<>();
    for (TravelerDataFrame dataFrame : dataFrames) {
      for (GeographicalPath region : dataFrame.getRegions()) {
        Position3D anchor = region.getAnchor();
        if (anchor != null) {
          targets.add(targetAt(anchor));
        }
      }
    }
    return targets;
  }

  private List<String> fetchGeofencePreviewGeohashes(String asn1Hex) {
    if (partnerClient == null || tokenManager == null) {
      log.warn("TIM geofence preview enabled but Partner API client/token manager unavailable");
      return List.of();
    }
    try {
      String token = tokenManager.getValidToken();
      GeofencePreviewResponse preview = partnerClient.previewGeofence(token, asn1Hex);
      if (preview == null || preview.getGeohashes() == null || preview.getGeohashes().isEmpty()) {
        return List.of();
      }
      return preview.getGeohashes();
    } catch (Exception e) {
      log.warn("TIM geofence preview request failed; falling back to data-frame regions", e);
      return List.of();
    }
  }
}
