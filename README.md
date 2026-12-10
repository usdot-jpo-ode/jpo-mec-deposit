[![GitHub Release](https://img.shields.io/github/v/release/usdot-jpo-ode/jpo-mec-deposit)](https://github.com/usdot-jpo-ode/jpo-mec-deposit/releases) [![Docker Hub Build](https://github.com/usdot-jpo-ode/jpo-mec-deposit/actions/workflows/dockerhub.yml/badge.svg?branch=develop)](https://github.com/usdot-jpo-ode/jpo-mec-deposit/actions/workflows/dockerhub.yml?query=branch:develop) [![Tests](https://github.com/usdot-jpo-ode/jpo-mec-deposit/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/usdot-jpo-ode/jpo-mec-deposit/actions/workflows/ci.yml?query=branch:develop) [![Docker Pulls](https://img.shields.io/docker/pulls/usdotjpoode/jpo-mec-deposit?label=Docker%20Pulls%20%28jpo-mec-deposit%20releases%29)](https://hub.docker.com/r/usdotjpoode/jpo-mec-deposit) [![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=usdot-jpo-ode_jpo-mec-deposit\&metric=alert_status)](https://sonarcloud.io/project/overview?id=usdot-jpo-ode_jpo-mec-deposit) [![License](https://img.shields.io/github/license/usdot-jpo-ode/jpo-ode)](https://github.com/usdot-jpo-ode/jpo-ode)


# jpo-mec-deposit

This project is intended to serve as a consumer application to subscribe to a Kafka topic of streaming JSON from the [ODE](https://github.com/usdot-jpo-ode/jpo-ode) and stream this data to MQTT based Mobile Edge Compute (MEC) datacenters depending on the provided configuration to allow for network based V2X integrations. This runs alongside the ODE and when deployed using Docker Compose, runs in a Docker container.

## Table of Contents

- [jpo-mec-deposit](#jpo-mec-deposit)
  - [Table of Contents](#table-of-contents)
  - [Release Notes](#release-notes)
  - [Usage](#usage)
    - [Run with Docker](#run-with-docker)
    - [Docker Compose Files](#docker-compose-files)
    - [Run with Vscode](#run-with-vscode)
      - [Launch Configurations](#launch-configurations)
        - [Generate GitHub Token](#generate-github-token)
  - [Configuration](#configuration)
    - [ETX MEC Deposit](#etx-mec-deposit)
      - [ETX MQTT Deposit](#etx-mqtt-deposit)
      - [ETX API Deposit](#etx-api-deposit)
    - [Confluent Cloud Integration](#confluent-cloud-integration)
      - [Environment variables](#environment-variables)
        - [Purpose \& Usage](#purpose--usage)
        - [Note](#note)
  - [Message Flow Diagrams](#message-flow-diagrams)
    - [ODE MQTT Publisher Message Flow](#ode-mqtt-publisher-message-flow)
    - [ODE API Publisher Message Flow](#ode-api-publisher-message-flow)
    - [GeoHash MQTT Publisher Message Flow](#geohash-mqtt-publisher-message-flow)
    - [V2X App API Integration](#v2x-app-api-integration)
  - [GeoHash MQTT Publisher](#geohash-mqtt-publisher)
    - [Overview](#overview)
    - [Architecture](#architecture)
    - [Message Processing Flow](#message-processing-flow)
    - [Publisher Configuration](#publisher-configuration)
  - [Development Setup](#development-setup)
    - [Integrated Development Environment (IDE)](#integrated-development-environment-ide)
    - [Dev Container Environment](#dev-container-environment)
    - [Checkstyle configuration](#checkstyle-configuration)
  - [Testing](#testing)
    - [Unit Tests](#unit-tests)

<!--
#############################################
############# Release Notes #############
#############################################
 -->

<a name="release-notes"></a>

## Release Notes

The current version and release history of the jpo-mec-deposit: [jpo-mec-deposit Release Notes](docs/Release_notes.md)

[Back to top](#table-of-contents)

<!--
#############################################
############# Usage #############
#############################################
 -->

<a name="usage"></a>

## Usage

### Run with Docker

1. Create a copy of `sample.env` and rename it to `.env`.
2. Create a copy of `jpo-utils/sample.env` and rename it to `.env` in the `jpo-utils` directory.
3. Update the variable `DOCKER_HOST_IP` to the local IP address of the system running docker in the `.env` file.
4. Generate GitHub Token
   1. Log into GitHub.
   2. Navigate to Settings -> Developer settings -> Personal access tokens.
   3. Click "New personal access token (classic)".
      1. As of now, GitHub does not support `Fine-grained tokens` for obtaining packages.
   4. Provide a name and expiration for the token.
   5. Select the `read:packages` scope.
   6. Click "Generate token" and copy the token.
   7. Copy the token name and token value into your `.env` file.
5. Run the following command to start the Docker Compose services: `docker compose up -d`

### Docker Compose Files

The following docker compose files are provided to help with development:

1. `docker-compose.yml` file can be used to spin up the depositor as a container.
2. `docker-compose-ode.yml` file can be used to spin up the depositor as a container along with the ODE.
3. `jpo-utils/docker-compose.yml` file can be used to spin up infrastructure services (kafka, mongo, etc.). Please refer to the [jpo-utils README](./jpo-utils/README.md) for more information.

To vary which services are started, use the `COMPOSE_PROFILES` environment variable. This project has a few profiles defined in the [sample.env](./sample.env) file. For further profiles from JPO Utils please refer to the [jpo-utils README](./jpo-utils/README.md) and [sample.env](./jpo-utils/sample.env).

### Run with Vscode

#### Launch Configurations

A launch.json file with some launch configurations have been included to allow developers to debug the project in VSCode. Please make sure your `.env` file is already created and populated with the correct values. Also, make sure to run docker compose up -d before running the launch configuration. Also add the following local configuration to allow for retrieval of GitHub hosted JAR files:

##### Generate GitHub Token

A GitHub token is required to pull artifacts from GitHub repositories. This is required to obtain the jpo-ode jars and must be done before attempting to build this repository.

1. Log into GitHub.
2. Navigate to Settings -> Developer settings -> Personal access tokens.
3. Click "New personal access token (classic)".
   1. As of now, GitHub does not support `Fine-grained tokens` for obtaining packages.
4. Provide a name and expiration for the token.
5. Select the `read:packages` scope.
6. Click "Generate token" and copy the token.
7. Copy the token name and token value into your `.env` file.
8. Create a copy of [settings.xml](jpo-mec-deposit/settings.xml) and save it to `~/.m2/settings.xml`
9. Update the variables in your `~/.m2/settings.xml` with the token value and target jpo-ode organization. Here is an example filled in `settings.xml` file:

```XML
<?xml version="1.0" encoding="UTF-8"?>
<settings>
    <activeProfiles>
        <activeProfile>default</activeProfile>
    </activeProfiles>
    <servers>
        <server>
            <id>github</id>
            <username>jpo_mec_deposit</username>
            <password>ghp_token-string-value</password>
        </server>
    </servers>
    <profiles>
        <profile>
            <id>default</id>
            <repositories>
                <repository>
                    <id>github</id>
                    <name>GitHub Apache Maven Packages</name>
                    <url>https://maven.pkg.github.com/usdot-jpo-ode/jpo-ode</url>
                    <snapshots>
                        <enabled>false</enabled>
                    </snapshots>
                </repository>
            </repositories>
        </profile>
    </profiles>
</settings>
```

To run the project through the launch configuration and start debugging, the developer can navigate to the Run panel (View->Run or Ctrl+Shift+D), select the configuration at the top, and click the green arrow or press F5 to begin.

[Back to top](#table-of-contents)

<!--
#############################################
############# Configuration #############
#############################################
 -->

<a name="configuration"></a>

## Configuration

### MQTT providers

`MQTT_PROVIDERS` lists the providers to publish to, by their key in the v2x-app-api, for example `etx,nmi,av`. Providers that are enabled in the API but not listed are not published to.

Each listed provider's broker, credentials, topics and payload format come from the API, using the `ETX_PARTNER_API_*` account. The API only returns the topics that account's role may publish to, so use one with the `DEPOSITOR` role. Adding a provider needs no code change here.

| Setting | Source |
| --- | --- |
| Broker address, TLS, sign-in type | `GET /prd/v3/providers` |
| Broker username and password | `GET /prd/v3/providers/{key}/credentials` |
| Topic, payload format and encoding per message type | `GET /prd/v3/providers/{key}/message-topics` |
| Geohash symbol and precision in topics | `GET /prd/v3/providers/{key}/acl-rules` |
| Which providers and message types to publish | Environment variables, described below |
| ETX certificate and broker address | `/prd/v3/providers/etx/registration` and `/connection` |
| ETX topics | Built in code |
| Local MB broker (takes precedence over an API provider named `mb` when enabled) | `MB_MQTT_*` environment variables |

Settings are loaded **once, at startup**. Restart the service after changing a provider in the API.

| At startup | What happens |
| --- | --- |
| The API is unreachable or returns a server error | Retries for about a minute, then startup fails |
| The API rejects the account (401 or 403) | Startup fails immediately |
| A listed provider is missing, disabled, or its settings can't be loaded | Logs an error and runs without it; startup fails if none are left |
| ETX registration fails | Startup fails |

Messages are never signed here. A provider that expects signed messages (NMI) gets the bytes as received, with a warning if they don't look signed.

#### Which messages go to which provider

Only ETX successes reset its registration failure count. ETX disconnections and publish failures advance it even if another provider succeeds. Skips and local throttling leave it unchanged.

Depositors consume ODE topics (BSM, PSM, SPAT, TIM, MAP, SDSM) and geohash-routed messages. `DEPOSITORS_*` variables, such as `DEPOSITORS_PSM_MQTT_ENABLED`, turn each one on or off for all providers. To override one provider, use `ETX_MQTT_BROKERS_ETX_DEPOSITORS_*`, `NMI_MQTT_BROKERS_NMI_DEPOSITORS_*`, `AV_MQTT_BROKERS_AV_DEPOSITORS_*` or `MB_MQTT_BROKERS_MB_DEPOSITORS_*`. A message type with no publish topic in the API is skipped for that provider.

In topics, the geohash symbol (`@`) becomes the message's geohash, one character per level. For example, `MAP/unsigned/J2735/DDOT/@` becomes `MAP/unsigned/J2735/DDOT/d/p/s/b/v/1/p`. SPAT has no location of its own, so it is published once a MAP for its intersection has arrived.

When `ETX_MQTT_MESSAGE_FORMAT` is `j2735_gr`, ETX receives a `GeoRoutedMsg` protobuf.

See [sample.env](./sample.env) for all variables. Use a distinct `KAFKA_CONSUMER_GROUP_ID` and `MQTT_CLIENT_ID_PREFIX` for each deployment.

#### Retained TIMs

A TIM is retained, so that subscribers that connect later still get it, only if all of these hold:

1. The provider uses MQTT 5 (its `version` in the API is `V5`). Retained messages need its message expiry.
2. The provider's TIM publish topic in the API has `retain: true`.
3. The message asks for it: every TIM from `topic.OdeTimJson`, and geohash messages whose `retain` field is set.

A retained TIM expires when its last data frame ends (`startYear`, `startTime` and `durationTime`), or at a geohash message's `expiresAt`, at most after the topic's `messageExpirySeconds`, which the API requires on retained topics.

A TIM that ends the TIM instead is published without retain, then an empty retained message clears its topics:
- every data frame has a `durationTime` of 0;
- or every data frame has already ended.

A geohash message with `retain` whose `expiresAt` has passed only clears its topic. The kafka-producer clears a removed deployment this way, sending its message with `expiresAt` 0.

The producer sends retained deployments on startup and change. It does not periodically refresh unchanged deployments. Set `messageExpirySeconds` to cover the intended deployment lifetime and leave broker-side retained expiry policies unset for these topics. The broker enforces the MQTT 5 Message Expiry Interval sent by jpo-mec-deposit. A shorter topic limit can remove an active deployment before a new subscriber joins. Indefinite deployments need republishing to outlive that limit.

On MQTT 5, the topic expiry also applies to non-retained publications. A cancellation attempts an empty retained clear on every target even when the live cancellation was throttled. Clears bypass the rate limit.

Each provider retries retained writes and clears that fail before MQTT client acceptance, once per second for up to five minutes. The in-memory queue holds at most 4,096 topics per provider. A newer write or clear supersedes any pending write on that topic. Retries subtract elapsed time from the expiry and never replay expired data. The original deposit result records the initial attempt. Broker refusals and failures after client acceptance are not retried here.

Monitor `mec-deposit.provider.mqtt.retry.discarded` for capacity, expiry and timeout drops. A restart loses pending writes. After an extended outage, reconcile stale broker entries and restart the producer to republish active deployments.

Give each TIM its own retained topic by ending the publish topic with a level named `packetId`, for example `TIM/unsigned/J2735/@/packetId`. mec-deposit replaces it with the TIM's packet ID in upper-case hex, read from the UPER bytes, or with `none` if the TIM has none or is signed (IEEE 1609.2), so signed TIMs in a cell share one retained topic. Subscribers use `TIM/unsigned/J2735/@/+`. Without that level, each geohash cell holds one retained TIM: the latest. ETX never gets retained messages.

#### Retained MAPs

For an API-managed broker, add its provider key to `MQTT_PROVIDERS` and enable `DEPOSITORS_GEOHASH_MQTT_ENABLED`. Configure MQTT 5, retention and expiry in the API. End the MAP publish topic with `/mapDeploymentId`, for example `MAP/DDOT/@/mapDeploymentId`. Subscribers can use `MAP/DDOT/@/+`.

Deploy a producer with MAP field 6 support before enabling retained MAPs. The producer in v2x-app-api #41 only includes fields 1-5. The kafka-producer must include a positive `map_deployment_id` (protobuf field 6) on publications and clears. Two deployments in one cell then have separate topics. To remove one, the producer sends its MAP bytes and ID with `retain=true` and `expiresAt` set to the Unix epoch. The depositor clears only that topic. It skips retained MAP requests without an ID or the required topic suffix. Direct MAP feeds publish to the `live` level without retention.

#### Monitoring

`/actuator/health` hides details by default. On a protected management endpoint, set `MANAGEMENT_ENDPOINT_HEALTH_SHOW_DETAILS=always` to see provider connectivity and topic counts. This exposes details for all health contributors to everyone with endpoint access. Use `when-authorized` with configured management authentication to restrict visibility. A disconnected provider does not change overall health.

Micrometer metrics are exposed for Prometheus scraping at `/actuator/prometheus` (port `8082`).

| Metric | Meaning |
| --- | --- |
| `mec-deposit.mqtt.publish{broker,outcome}` | Messages sent to a provider, or not |
| `mec-deposit.provider.mqtt.dropped{provider,reason}` | Not sent: `rate_limit`, `disconnected`, `circuit_open`, `max_pending` (client pending limit), `queue_full` (connection queue full), `error` or `refused` (by an MQTT 5 broker) |
| `mec-deposit.provider.mqtt.skipped{provider,message.type}` | No usable topic or payload format |
| `mec-deposit.provider.mqtt.format.mismatch{provider,message.type}` | Sent, but signed when it should be unsigned or the reverse |
| `mec-deposit.provider.mqtt.retained{provider}` | Messages sent retained |
| `mec-deposit.provider.mqtt.cleared{provider,reason}` | Retained messages cleared: `cancelled`, `expired` or `requested` (by the kafka-producer) |

Messages on `METRICS_KAFKA_TOPIC` have `success: true` if the message was sent to at least one provider, and `mqttBrokerTargets` lists which. Otherwise `errorMessage` gives the reason. A message the broker refuses, for example because the account may not publish to the topic, still counts as sent. MQTT 5 brokers (a provider whose `version` in the API is `V5`) report refusals if the topic's QoS is 1 or 2: the first for each top topic level is logged, and all are counted as `refused`.

### ETX API Deposit

The ETX API Deposit is a feature that allows the depositor to deposit messages to an ETX API. This is done by setting the `ETX_API_ENABLED` environment variable to `True` and providing the necessary ETX API configuration. Please refer to the [sample.env](./sample.env) file for the necessary environment variables.

### Confluent Cloud Integration

Rather than using a local kafka instance, this project can utilize an instance of kafka hosted by Confluent Cloud via SASL.

#### Environment variables

##### Purpose & Usage

- The `KAFKA_BOOTSTRAP_SERVERS` environment variable is used to communicate with the bootstrap server that the instance of Kafka is running on.
- The `SPRING_PROFILES_ACTIVE` environment variable specifies what type of kafka connection will be attempted and is used to check if Confluent should be utilized.
- The `CONFLUENT_KEY` and `CONFLUENT_SECRET` environment variables are used to authenticate with the bootstrap server.

##### Note

This has only been tested with Confluent Cloud but technically all SASL authenticated Kafka brokers can be reached using this method.

[Back to top](#table-of-contents)

<!--
#############################################
############# Message Flow Diagrams #############
#############################################
-->

<a name="message-flow-diagrams"></a>

## Message Flow Diagrams

The following diagrams illustrate the different message flow patterns supported by jpo-mec-deposit for publishing V2X messages to ETX MEC platforms.

### ODE MQTT Publisher Message Flow

The ODE MQTT Publisher flow handles direct publishing of ODE processed messages (BSM, PSM, TIM, SPaT, MAP, SDSM, etc.) to the Verizon MEC MQTT Server.

![ODE MQTT Publisher Message Flow](docs/ode-mqtt-publisher-diagram.png)

**Key Steps:**

1. **Get Keycloak Token**: The jpo-mec-deposit consumer requests a Keycloak token from the Partner Backend API for authentication.
2. **Request Certificate + MQTT URL**: The consumer requests the necessary certificate and MQTT URL from the Partner Backend API.
3. **ODE Processed Messages**: JPO ODE sends processed messages (BSM, PSM, TIM, SPaT, MAP, SDSM, etc.) to the jpo-mec-deposit Kafka consumers.
4. **MQTT Regional Publish**: The consumer publishes messages directly to the Verizon MEC MQTT Server using MQTT.

The Partner Backend API handles authentication with Keycloak, retrieves certificates and MQTT URLs from the Verizon ETX Registration API, and manages logging and TIM configuration in PostgreSQL.

### ODE API Publisher Message Flow

The ODE API Publisher flow handles publishing messages via the ETX Configuration API, allowing for geofence-based message deployment.

![ODE API Publisher Message Flow](docs/ode-api-publisher-diagram.png)

**Key Steps:**

1. **Get Keycloak Token**: The jpo-mec-deposit consumer requests a Keycloak token from the Partner Backend API.
2. **Request Certificate + MQTT URL**: The consumer requests certificate and MQTT URL from the Partner Backend API.
3. **ODE Processed Messages**: JPO ODE sends processed messages (TIM & MAP) to the jpo-mec-deposit protobuf consumer.
4. **API Deployed Message Payload**: The Partner Backend API deploys the message payload to the Verizon MEC MQTT Server.
5. **Deploy Configuration with Geofence**: The Partner Backend API deploys a configuration with geofence for the message payload to the Verizon ETX Configuration API.

This flow enables region-based message publishing through the Configuration API, which then publishes V2X messages for the defined region to the MQTT Server.

### GeoHash MQTT Publisher Message Flow

The GeoHash MQTT Publisher flow handles publishing V2X messages using geohash-based routing through Kafka and MQTT.

![GeoHash MQTT Publisher Message Flow](docs/geohash-mqtt-publisher-diagram.png)

**Key Steps:**

1. **Get Keycloak Token**: The jpo-mec-deposit consumer requests a Keycloak token from the Partner Backend API.
2. **Request Certificate + MQTT URL**: The consumer requests certificate and MQTT URL from the Partner Backend API.
3. **Publishing V2X Messages**: V2X messages are published in `geoHashRoutedMsg` protobuf definitions to a Config Kafka publisher.
4. **MQTT Publish**: The consumer publishes to the configured MQTT broker targets (the providers in `MQTT_PROVIDERS`, and MB if enabled).

The Partner Backend API manages authentication, certificate retrieval, and interacts with PostgreSQL for logging, TIM configuration, and user database operations. PostgreSQL publishes TIM deployment configurations to the Config Kafka publisher, which feeds into the geohash routing system.

### V2X App API Integration

The V2X App API serves as the central application interface for authentication, registration, and data management in the V2X ecosystem. jpo-mec-deposit integrates with the V2X App API to obtain authentication tokens, ETX certificates, and MQTT connection details.

![V2X App API Architecture](docs/v2x-api-diagram.png)

**Key Components:**

- **V2x App API**: Central hub that provides:
  - Authentication services via Keycloak integration
  - ETX certificate and MQTT URL retrieval from Verizon ETX Registration API
  - TIM mappings and configuration management
  - Logging and configuration storage in PostgreSQL

- **Integration Points with jpo-mec-deposit**:
  - **Get Keycloak Token**: jpo-mec-deposit requests authentication tokens from the V2X App API
  - **Request/Validate ETX Certificate + MQTT URL**: jpo-mec-deposit obtains necessary credentials and endpoint information for connecting to the Verizon MEC MQTT Server

- **Supporting Services**:
  - **Keycloak**: Identity and access management, authenticates requests from V2X App API
  - **PostgreSQL**: Stores logging data, TIM configuration, and serves as Keycloak's backing user database
  - **Verizon ETX Registration API**: Provides certificate and MQTT URL retrieval
  - **TIM Kafka Publisher**: Publishes geohash-routed messages consumed by jpo-mec-deposit

**Message Flow:**

The V2X App API orchestrates the authentication and registration flow:

1. jpo-mec-deposit requests a Keycloak token from the V2X App API
2. V2X App API authenticates with Keycloak (which uses PostgreSQL for user data)
3. jpo-mec-deposit requests ETX certificate and MQTT URL from the V2X App API
4. V2X App API retrieves credentials from the Verizon ETX Registration API
5. jpo-mec-deposit uses the obtained credentials to publish messages to the Verizon MEC MQTT Server

For more detailed information about the V2X App API, including setup, configuration, and API documentation, please refer to the [V2X App API GitHub repository](https://github.com/usdot-fhwa-stol/v2x-app-api).

[Back to top](#table-of-contents)

<!--
#############################################
############# GeoHash MQTT Publisher #############
#############################################
-->

<a name="geohash-mqtt-publisher"></a>

## GeoHash MQTT Publisher

### Overview

The GeoHash MQTT Publisher (`GeohashMqttPublisher`) consumes `GeoHashRoutedMsg` protobuf messages from Kafka and publishes to MQTT. For API providers and **MB**, it publishes the **inner ASN.1 bytes** to their topics (from the API, or `v1/g32/...` for MB). When **ETX** is active, it publishes an **ETX-specific wire form**: raw ASN.1 if `j2735`, or a serialized `GeoHashRoutedMsg` (timestamp + geohash + inner bytes) when the ETX MQTT message format is `j2735_gr`—matching the split used by regional JSON depositors (other providers receive the decoded bytes in the payload encoding set in the API).

### Architecture

The GeoHash MQTT Publisher operates as a Kafka consumer that:

- **Consumes**: `GeoHashRoutedMsg` protobuf messages from a configured Kafka topic
- **Extracts**: Original V2X message bytes and geohash from the protobuf
- **Publishes**: Fan-out to enabled MQTT broker targets with per-broker payloads and topics (as described above)

**Key Components:**

- **GeoHashRoutedMsg**: Input protobuf message containing:
  - Original message bytes (ASN.1 encoded V2X message)
  - Timestamp
  - Geohash string (base32 encoded geographic identifier)

- **ETX `j2735_gr` wire payload**: Serialized `GeoHashRoutedMsg` built from those inner bytes, the consumption timestamp, and the geohash (ETX only when configured).

### Message Processing Flow

1. **Kafka Consumption**: The publisher listens to the configured Kafka topic (default: `topic.GeoHashRoutedMsg`) using a byte array consumer.

2. **Message Parsing**:
   - Parses the incoming `GeoHashRoutedMsg` protobuf message
   - Extracts the original message bytes and geohash string

3. **Geohash Processing**:
   - Converts the geohash string to a `GeoHash` object
   - Extracts latitude and longitude coordinates from the geohash originating point

4. **Message Type Detection**:
   - Analyzes the original message bytes to detect the V2X message type (BSM, PSM, TIM, SPaT, MAP, SDSM, etc.)
   - Defaults to TIM if detection fails

5. **Topic Generation**:
   - Builds MQTT topic using the geohash, detected message type, and configuration properties
   - Topic structure includes: namespace (REGIONAL or REGIONAL_STATIC), geohash path, message type, vendor, client type/subtype, and message format
   - Uses geohash directly to avoid redundant coordinate conversions

6. **Per-broker payload and publish**:
   - Publishes to each listed provider using its topic and payload format from the API
   - Computes the ETX topic and publishes the **ETX wire payload** (raw or `GeoHashRoutedMsg` per `j2735` / `j2735_gr`) when `etx` is listed

7. **Metrics & Logging**:
   - Records processing success/failure metrics
   - Logs debug information including topic, message type, and geohash

### Publisher Configuration

The GeoHash MQTT Publisher is enabled by setting the following environment variables:

```bash
# Providers to publish to
MQTT_PROVIDERS="etx"

# Enable GeoHash MQTT Publisher
DEPOSITORS_GEOHASH_MQTT_ENABLED="True"

# Kafka topic for GeoHashRoutedMsg messages
DEPOSITORS_GEOHASH_MQTT_KAFKA_TOPIC="topic.GeoHashRoutedMsg"
```

**Additional Configuration Properties:**

- `mec-deposit.etx.mqtt.precision`: Geohash precision (default: 7, range: 6-8)
- `mec-deposit.etx.mqtt.vendor`: Vendor identifier for MQTT topics
- `mec-deposit.etx.mqtt.message-format`: Message format for the ETX leg (`j2735` raw ASN.1 on the wire, or `j2735_gr` to wrap in `GeoRoutedMsg` / `GeoHashRoutedMsg` as above)
- `mec-deposit.etx.client-type`: Client type (e.g., "Software")
- `mec-deposit.etx.client-sub-type`: Client subtype (e.g., "Application")

**Conditional Activation:**

The publisher runs when geohash MQTT is enabled for at least one provider in `MQTT_PROVIDERS` (or MB): `DEPOSITORS_GEOHASH_MQTT_ENABLED`, plus the optional overrides for one provider.

**Kafka Consumer Group:**

The publisher uses a dedicated consumer group: `${spring.kafka.consumer.group-id}-geohash-mqtt-publisher`

This ensures that geohash messages are processed independently from other message types and allows for separate scaling and monitoring.

[Back to top](#table-of-contents)

<!--
#############################################
############# Development Setup #############
#############################################
-->

<a name="development-setup"></a>

## Development Setup

### Integrated Development Environment (IDE)

Install the IDE of your choice:

- VSCode (Recommended): [https://code.visualstudio.com/](https://code.visualstudio.com/)
- Eclipse: [https://eclipse.org/](https://eclipse.org/)
- STS: [https://spring.io/tools/sts/all](https://spring.io/tools/sts/all)
- IntelliJ: [https://www.jetbrains.com/idea/](https://www.jetbrains.com/idea/)

### Dev Container Environment

The project can be reopened inside a dev container in VSCode. This environment should have all the necessary dependencies to debug the ODE and its submodules. When attempting to run scripts in this environment, it may be necessary to make them executable with "chmod +x" first.

### Checkstyle configuration

This project uses [Checkstyle](https://github.com/checkstyle/checkstyle) with a modified version
of Google's Java Style guide to weakly enforce style standards. To configure Checkstyle with your
chosen IDE follow one of the following guides. This repo's checkstyle configuration file can be found
[here](checkstyle.xml). For a quick guide to Checkstyle, check out this short [article](https://www.baeldung.com/checkstyle-java).

- [Intellij](https://plugins.jetbrains.com/plugin/1065-checkstyle-idea)
- [VSCode](https://code.visualstudio.com/docs/java/java-linting#_checkstyle)
- [Eclipse](https://checkstyle.org/eclipse-cs/#!/project-setup)

If you prefer the command line for your checkstyle output. You can run `mvn checkstyle:check` to
check the whole project. See [Checkstyle's Github](https://github.com/checkstyle/checkstyle) for more info.

[Back to top](#table-of-contents)

## Testing

### Unit Tests

To run the unit tests, reopen the project in the provided dev container and run the following command:

```bash
cd jpo-mec-deposit
mvn test
```

This will run the unit tests and provide a report of the results.
