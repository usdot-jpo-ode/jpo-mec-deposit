package us.dot.its.jpo.ode.mec.deposit.services.depositors.api;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import us.dot.its.jpo.ode.mec.deposit.MecDepositProperties;
import us.dot.its.jpo.ode.mec.deposit.config.condition.ConditionalOnEtxProvider;
import us.dot.its.jpo.ode.mec.deposit.etx.EtxProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerClient;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerTokenManager;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.services.base.AbstractApiDepositor;
import us.dot.its.jpo.ode.model.OdeMessageFrameData;

/**
 * Depositor for handling MAP messages via ETX API integration.
 */
@Component
@Slf4j
@ConditionalOnEtxProvider
@ConditionalOnProperty(value = "mec-deposit.etx.mqtt-brokers.etx.depositors.map.api.enabled",
    havingValue = "true")
public class MapApiDepositor extends AbstractApiDepositor {

  /**
   * Constructs a new MapApiDepositor.
   *
   * @param mecDepositProperties Configuration properties for MEC deposit
   * @param etxProperties ETX-specific configuration properties
   * @param etxApi Service for interacting with ETX API
   * @param tokenManager Manager for ETX authentication tokens
   * @param meterRegistry Registry for metrics collection
   * @param kafkaTemplate Template for Kafka operations
   */
  public MapApiDepositor(MecDepositProperties mecDepositProperties, EtxProperties etxProperties,
      PartnerClient etxApi, PartnerTokenManager tokenManager, MeterRegistry meterRegistry,
      KafkaTemplate<String, String> kafkaTemplate) {
    super(mecDepositProperties, etxProperties, etxApi, tokenManager, meterRegistry, kafkaTemplate,
        EtxMessageType.MAP);
  }

  /**
   * Listens for MAP messages on the configured Kafka topic and deposits them via the ETX API.
   *
   * @param message The MAP message to deposit
   */
  @KafkaListener(topics = "${mec-deposit.etx.mqtt-brokers.etx.depositors.map.api.kafka-topic}",
      groupId = "${spring.kafka.consumer.group-id}-map-api-depositor",
      concurrency = "${spring.kafka.listener.concurrency:1}",
      containerFactory = "kafkaListenerContainerFactory")
  public void mapDepositListener(String message) {
    String odeReceivedAt = null;
    String asn1Hex = "";
    try {
      OdeMessageFrameData msg = mapper.readValue(message, OdeMessageFrameData.class);
      odeReceivedAt = msg.getMetadata().getOdeReceivedAt();

      asn1Hex = msg.getMetadata().getAsn1();
      String token = tokenManager.getValidToken();

      LocalDateTime depositedAt = LocalDateTime.now(ZoneOffset.UTC);
      partnerApi.deposit(token, asn1Hex);
      log.debug("Depositing MAP message to ETX API");

      handleProcessingSuccess(null, odeReceivedAt, depositedAt, asn1Hex);
    } catch (Exception e) {
      handleProcessingError(e, null,
          odeReceivedAt != null ? Instant.parse(odeReceivedAt).toEpochMilli() : 0, asn1Hex);
    }
  }
}
