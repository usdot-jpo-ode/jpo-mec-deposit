package us.dot.its.jpo.ode.mec.deposit.services.depositors.mqtt;

import ch.hsr.geohash.GeoHash;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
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
import us.dot.its.jpo.ode.mec.deposit.MecDepositProperties;
import us.dot.its.jpo.ode.mec.deposit.config.condition.ConditionalOnAnyMqttBrokerMqttDepositor;
import us.dot.its.jpo.ode.mec.deposit.etx.EtxProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.mqtt.EtxMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.EtxMqttNamespace;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.GeoHashRoutedMsg;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.MqttFanoutPublishResult;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTarget;
import us.dot.its.jpo.ode.mec.deposit.services.base.AbstractMqttDepositor;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxBrokerPublisher;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxMqttPublishService;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.DepositMessage;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.MultiBrokerPublishService;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.Retention;
import us.dot.its.jpo.ode.mec.deposit.utils.MessageTypeDetector;
import us.dot.its.jpo.ode.mec.deposit.utils.mqtt.EtxMqttTopicBuilder;

/**
 * Publisher for handling geohash-routed messages via multi-broker MQTT fanout. Consumes
 * {@link GeoHashRoutedMsg} protobuf messages from Kafka, converts the geohash to lat/lon
 * coordinates, and fans out to configured MQTT brokers.
 */
@Component
@Slf4j
@ConditionalOnAnyMqttBrokerMqttDepositor("geohash")
public class GeohashMqttPublisher extends AbstractMqttDepositor {
  private final MultiBrokerPublishService multiBrokerPublishService;

  /**
   * Primary Spring constructor.
   */
  @Autowired
  public GeohashMqttPublisher(MecDepositProperties mecDepositProperties,
      EtxProperties etxProperties, EtxMqttProperties mqttProperties,
      @Nullable EtxMqttPublishService mqttService, MeterRegistry registry,
      MultiBrokerPublishService multiBrokerPublishService,
      KafkaTemplate<String, String> kafkaTemplate) {
    super(mecDepositProperties, etxProperties, mqttProperties, EtxMessageType.BSM, mqttService,
        registry, kafkaTemplate);
    this.multiBrokerPublishService = multiBrokerPublishService;
  }

  /**
   * Backward-compatible constructor used by unit tests.
   */
  public GeohashMqttPublisher(MecDepositProperties mecDepositProperties,
      EtxProperties etxProperties, EtxMqttProperties mqttProperties,
      EtxMqttPublishService mqttService, MeterRegistry registry,
      KafkaTemplate<String, String> kafkaTemplate) {
    this(mecDepositProperties, etxProperties, mqttProperties, mqttService, registry,
        new MultiBrokerPublishService(
            List.of(new EtxBrokerPublisher(mqttService, mqttProperties)), registry),
        kafkaTemplate);
  }

  /**
   * Listens for GeoHashRoutedMsg protobuf messages from Kafka and fans out to MQTT brokers. A
   * message with {@code retain} set is retained where the provider allows it, until its
   * {@code expiresAt}; one with
   * {@code retain} set and no bytes clears the geohash's retained TIM.
   *
   * @param geoHashRoutedMsgBytes The GeoHashRoutedMsg protobuf message bytes from Kafka
   */
  @KafkaListener(topics = "${mec-deposit.etx.mqtt-brokers.etx.depositors.geohash.mqtt.kafka-topic}",
      groupId = "${spring.kafka.consumer.group-id}-geohash-mqtt-publisher",
      concurrency = "${spring.kafka.listener.concurrency:1}",
      containerFactory = "byteArrayKafkaListenerContainerFactory")
  public void geohashPublishListener(byte[] geoHashRoutedMsgBytes) {
    String asn1Hex = "";
    LocalDateTime depositedAt = LocalDateTime.now(ZoneOffset.UTC);

    try {
      GeoHashRoutedMsg geoHashRoutedMsg = GeoHashRoutedMsg.parseFrom(geoHashRoutedMsgBytes);

      byte[] originalMessageBytes = geoHashRoutedMsg.getMsgBytes().toByteArray();
      String geohash = geoHashRoutedMsg.getGeohash();
      if (originalMessageBytes.length == 0) {
        if (geoHashRoutedMsg.getRetain()) {
          clearRetained(geohash);
        }
        return;
      }

      asn1Hex = Hex.toHexString(originalMessageBytes);

      final GeoHash geohashObject = GeoHash.fromGeohashString(geohash);
      EtxMessageType detectedMessageType =
          MessageTypeDetector.detectMessageType(originalMessageBytes);
      if (detectedMessageType == null) {
        detectedMessageType = EtxMessageType.TIM;
      }

      double latitude = geohashObject.getOriginatingPoint().getLatitude();
      double longitude = geohashObject.getOriginatingPoint().getLongitude();
      EtxMessageType type = detectedMessageType;
      Supplier<Set<String>> etxTopics = () -> Set.of(EtxMqttTopicBuilder.buildTopicFromGeohash(
          EtxMqttNamespace.REGIONAL, geohash, type, mqttProperties.getPrecision(),
          mqttProperties.getVendor(), mqttProperties.getMessageFormat(),
          etxProperties.getClientType(), etxProperties.getClientSubType()));
      Instant depositedInstant = depositedAt.toInstant(ZoneOffset.UTC);
      MqttFanoutPublishResult fanout = multiBrokerPublishService.publish(
          new DepositMessage(type, originalMessageBytes, depositedInstant, latitude, longitude,
              List.of(MessageTarget.in(geohash)), etxTopics,
              retention(geoHashRoutedMsg, depositedInstant)),
          provider -> etxProperties.isMqttDepositorEnabled(provider, "geohash"));
      log.debug("Published {} for geohash {} to {}", type, geohash, fanout.topics());

      handleResult(fanout, depositedInstant.toString(), depositedAt, asn1Hex, type);
    } catch (Exception e) {
      handleProcessingError(e, null, depositedAt.toInstant(ZoneOffset.UTC).toEpochMilli(),
          asn1Hex);
    }
  }

  /**
   * Retained if the message asks to be, until its {@code expiresAt} if set. One whose
   * {@code expiresAt} has passed only clears its topic: the kafka-producer sends a removed
   * deployment's message with {@code expiresAt} 0 to clear it.
   */
  static Retention retention(GeoHashRoutedMsg msg, Instant now) {
    if (!msg.getRetain()) {
      return Retention.NONE;
    }
    if (!msg.hasExpiresAt()) {
      return Retention.retain(null);
    }
    Instant expiresAt =
        Instant.ofEpochSecond(msg.getExpiresAt().getSeconds(), msg.getExpiresAt().getNanos());
    long secondsLeft = Duration.between(now, expiresAt).toSeconds();
    if (secondsLeft > 0) {
      return Retention.retain(secondsLeft);
    }
    return Retention.clear(msg.getExpiresAt().getSeconds() == 0 ? "requested" : "expired");
  }

  /**
   * Clears the retained TIM in a geohash, on the providers that retain them. Without the message
   * its type is unknown; the kafka-producer only asks for TIMs to be retained. Without its bytes
   * there is no packet ID either, so a topic ending in {@code packetId} becomes {@code .../none}
   * and the per-packet retained TIMs are left alone. The kafka-producer instead clears a removed
   * TIM by sending its bytes with {@code expiresAt} 0.
   */
  private void clearRetained(String geohash) {
    MqttFanoutPublishResult result = multiBrokerPublishService.publish(
        new DepositMessage(EtxMessageType.TIM, new byte[0], Instant.now(), null, null,
            List.of(MessageTarget.in(geohash)), Set::of, Retention.clear("requested")),
        provider -> etxProperties.isMqttDepositorEnabled(provider, "geohash"));
    log.debug("Cleared retained TIM for geohash {} on {}", geohash, result.topics());
  }
}
