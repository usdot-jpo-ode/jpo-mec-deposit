JPO MEC Deposit Release Notes
----------------------------

Version 3.0.0
----------------------------------------

### **Summary**

MQTT providers are now configured in the v2x-app-api instead of environment variables. **This is a breaking release**; follow the upgrade guide below.

- **Providers come from the API**: brokers, credentials, topics, geohash precision and payload formats are loaded once at startup. `MQTT_PROVIDERS` lists the ones to publish to, and a new one needs no code change.
- **Each provider gets its own topics, payload encoding and broker sign-in** from the API. This fixes AV, which version 2 sent NMI's topics with no username or password.
- **Only topics listed in the API are published**: other message types are skipped. This can stop NMI MAP, SPAT, TIM and SDSM, so check its topics before upgrading.
- **ETX registration and connection** use the v3 endpoints.
- **Provider status** in `/actuator/health` is informational. Details stay hidden unless operators enable them.
- **Metrics**: `mec-deposit.{nmi,av,mb}.mqtt.circuit.skipped` are replaced by `mec-deposit.provider.mqtt.dropped{provider,reason="circuit_open"}`.
- **MQTT 5**: each provider connects with the MQTT version the API gives it (`V5` or `V3_1_1`). Providers without one use 3.1.1.
- **QoS for each topic** comes from the API's message topics (0 if unset).
- MQTT 5 topic expiry applies to live publications too. Failed retained submissions and clears retry in memory for up to five minutes, with the latest write per topic taking precedence. Cancellations clear every target even under throttling.
- **Retained TIMs**: TIMs can be retained on MQTT 5 providers whose TIM publish topic is marked `retain` in the API, so subscribers that connect later still get them. Each expires when its last data frame ends, at most after the topic's `messageExpirySeconds`. A TIM whose data frames all have a `durationTime` of 0, or have all ended, clears the retained TIM on its topics. Geohash messages are retained when the kafka-producer sets `retain`, until their `expiresAt`, and cleared when it sends a removed deployment's message with `expiresAt` 0. A publish topic level named `packetId` is replaced with the TIM's packet ID, so each TIM in a cell is retained on its own topic. ETX never gets retained messages.
- **Deposit metrics** report success, and list a provider, only if the message was sent. Messages that were rate limited or had no connection used to count as sent.

### **Upgrade guide**

1. Use a v2x-app-api deployment that has the v3 provider endpoints and migration 011, which serves each provider's MQTT version.
2. In the API, enable each provider and check that its ACL rules and message topics list the message types to publish. Only BSM and PSM are listed by default. Providers that sign in with a username and password also need their credentials stored.
3. Give the `ETX_PARTNER_API_USERNAME` account the `DEPOSITOR` role.
4. Update the environment, then deploy 3.0.0:

| Remove | Replace with |
| --- | --- |
| `ETX_ENABLED`, `NMI_MQTT_ENABLED`, `AV_MQTT_ENABLED`, `ETX_MQTT_BROKER_TYPE`, `ETX_MQTT_MULTI_BROKER_ENABLED`, `ETX_MQTT_MULTI_BROKER_TARGETS` | `MQTT_PROVIDERS`, e.g. `etx,nmi,av` |
| `NMI_MQTT_BROKER_URI`, `AV_MQTT_BROKER_URI`, `NMI_MQTT_PRECISION`, `AV_MQTT_PRECISION` | The provider's settings in the API |
| `NMI_MQTT_CLIENT_ID`, `AV_MQTT_CLIENT_ID` | `MQTT_CLIENT_ID_PREFIX` (default `jpo-mec-deposit`, which gives the same IDs as before) |
| `NMI_MQTT_QOS`, `AV_MQTT_QOS` | The topic's `qos` in the API |
| `NMI_MQTT_PUBLISH_RATE`, `AV_MQTT_PUBLISH_RATE` | `MQTT_PUBLISH_RATE` |
| `NMI_MQTT_CIRCUIT_BREAKER_FAILURE_THRESHOLD`, `AV_MQTT_CIRCUIT_BREAKER_FAILURE_THRESHOLD` | `MQTT_CIRCUIT_BREAKER_FAILURE_THRESHOLD` |
| `ETX_MQTT_BROKER_URI`, `ETX_MQTT_USE_TLS`, `ETX_MQTT_USE_REGISTRATION` | Nothing; ETX always registers and uses TLS |

MB no longer needs the ETX multi-broker settings; its `MB_MQTT_*` settings are unchanged. The per-message toggles (`*_DEPOSITORS_*`) are unchanged. To roll back, redeploy 2.x with its old environment.

----------------------------------------

Version 2.0.0
----------------------------------------

### **Summary**

Multi-broker MQTT fanout support and depositor layer refactor. The main updates in this version include:

- **Multi-broker MQTT fanout**: messages are now fanned out simultaneously to ETX, NMI, AV, and MB broker targets via the new `MultiBrokerPublishService` and `BrokerPublisher` interface.
- **New broker publish services**: full publish service implementations for NMI (`NmiMqttPublishService`), AV (`AvMqttPublishService`), and MB (`MbMqttPublishService`), each with independent connection management and circuit breaker logic.
- **New PSM MQTT depositor**: `PsmMqttDepositor` with multi-broker fanout support.
- **New MAP MQTT depositor tests**: `MapMqttDepositor` fully covered with unit tests.
- **Geohash publisher enhancements**: topic-building logic moved into `GeohashMqttPublisher` with comprehensive unit tests added.
- **TIM MQTT depositor**: geofence preview functionality added.
- **Depositor refactor**: all depositor classes moved from `services/etx/depositors/` to `services/depositors/` and renamed to remove the `Etx` prefix (e.g. `EtxBsmMqttDepositor` → `BsmMqttDepositor`). `@KafkaListener` topics and feature-flag property keys are unchanged.
- **Abstract base class rename**: `AbstractEtxDepositor` → `AbstractDepositor`, `AbstractEtxMqttDepositor` → `AbstractMqttDepositor`, `AbstractEtxApiDepositor` → `AbstractApiDepositor`.
- **Partner API rename**: `EtxPartnerClient` → `PartnerClient`, `EtxPartnerApiProperties` → `PartnerApiProperties`, `EtxTokenManager` → `PartnerTokenManager`.
- **Feature flags**: `@ConditionalOnAnyMqttBrokerMqttDepositor` annotation introduced to gate each depositor bean on its per-broker configuration.
- **Prometheus metrics**: actuator endpoint enabled and configured.
- **Message signature detection**: `MessageTypeDetector` enhanced to handle signed messages.
- **Build fix**: `maven-dependency-plugin` added to unpack protobuf WKT protos before compilation, resolving `PROTOC FAILED` errors on `mvn clean` builds.
- **jpo-ode dependency**: bumped from 5.1.0 to 6.0.0.

## **Pull Requests**

- [PR#](https://github.com/usdot-jpo-ode/jpo-mec-deposit/pull/): Multi-broker MQTT fanout and depositor refactor

----------------------------------------

Version 1.0.0
----------------------------------------

### **Summary**

First public release of JPO-MEC-DEPOSIT. The main updates in this version includes:

- Removal of JAR files for ODE library references in favor of using GitHub Artifacts.
- Intersection Filtering Configuration to allow for selecting only certain intersections for the ETX depositor.
- Additional MQTT MEC Deposit application for SDSM messages to the ETX.

## **Pull Requests**

- [PR5](https://github.com/usdot-jpo-ode/jpo-mec-deposit/pull/5): Intersection Filtering Configuration
- [PR6](https://github.com/usdot-jpo-ode/jpo-mec-deposit/pull/6): SDSM Depositor
- [PR7](https://github.com/usdot-jpo-ode/jpo-mec-deposit/pull/7): JPO ODE GitHub artifacts and schema updates.

----------------------------------------

Version 0.1.0
----------------------------------------

### **Summary**

The main updates include:

- Spring Boot initial application structure
- Rate Limiting Thread Safety
- Fix ETX Clear TIM feature flag
- Rich feature flag configuration of the application
- Optional Kafka authentication configuration
- Initial MEC Deposit application for MAP, SPaT, TIM, and BSM messages to the ETX.
  - API Deposit support - meant for long lasting messages (e.g. MAP, TIM, etc.)
  - MQTT Deposit support - meant for short lasting messages (e.g. BSM, SPaT, etc.)

## **Pull Requests**

- [PR1](https://github.com/usdot-jpo-ode/jpo-mec-deposit/pull/1): Repository Init Structure
- [PR2](https://github.com/usdot-jpo-ode/jpo-mec-deposit/pull/2): Fix ETX Clear TIM feature flag
- [PR3](https://github.com/usdot-jpo-ode/jpo-mec-deposit/pull/3): Rate Limiting Thread Safety
