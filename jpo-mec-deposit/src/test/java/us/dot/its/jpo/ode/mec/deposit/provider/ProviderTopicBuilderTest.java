package us.dot.its.jpo.ode.mec.deposit.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import us.dot.its.jpo.ode.mec.deposit.models.provider.AclRuleResponse.Geohash;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTarget;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTopicsResponse.MessageTopic;
import us.dot.its.jpo.ode.mec.deposit.utils.mqtt.EtxMqttTopicBuilder;

class ProviderTopicBuilderTest {
  private static final double LAT = 42.3314;
  private static final double LON = -83.0458;

  private static Optional<String> build(String topic, Geohash geohash, MessageTarget target) {
    return ProviderTopicBuilder
        .build(new MessageTopic("MAP", topic, "UNSIGNED_UPER", "BINARY", geohash), target);
  }

  @ParameterizedTest
  @CsvSource({"42.3314,-83.0458", "39.7,-105.2", "-33.86,151.2", "0,0"})
  void nmiTopicMatchesTheTopicUsedBefore(double lat, double lon) {
    String before =
        "v1/g32/" + EtxMqttTopicBuilder.getPubGeoHash(lat, lon, 7).replace("/-", "") + "/18";
    assertEquals(Optional.of(before),
        build("v1/g32/@/18", new Geohash("@", 7), MessageTarget.at(lat, lon)));
  }

  @Test
  void packetIdLevelBecomesThePacketId() {
    MessageTopic tim =
        new MessageTopic("TIM", "TIM/unsigned/J2735/@/packetId", "UNSIGNED_UPER", "BINARY", null);
    assertEquals(Optional.of("TIM/unsigned/J2735/d/q/c/j/r/6/19F9EE184339CF03E4"),
        ProviderTopicBuilder.build(tim, MessageTarget.in("dqcjr6"), "19F9EE184339CF03E4"));
    assertEquals(Optional.of("TIM/unsigned/J2735/d/q/c/j/r/6/none"),
        ProviderTopicBuilder.build(tim, MessageTarget.in("dqcjr6")));
  }

  @Test
  void nmiTopicFromGeohash() {
    assertEquals(Optional.of("v1/g32/9/x/j/7/k/u/k/31"),
        build("v1/g32/@/31", new Geohash("@", 7), MessageTarget.in("9xj7kukzz")));
    assertEquals(Optional.of("v1/g32/9/x/j/7/k/31"),
        build("v1/g32/@/31", new Geohash("@", 7), MessageTarget.in("9xj7k")));
  }

  @Test
  void topicWithoutGeohashNeedsNoLocation() {
    assertEquals(Optional.of("MAP/DDOT"), build("MAP/DDOT", null, MessageTarget.UNKNOWN));
  }

  @Test
  void symbolAndPrecisionComeFromTheApi() {
    assertEquals(Optional.of("t/d/p/s/b/x"),
        build("t/$/x", new Geohash("$", 4), MessageTarget.at(LAT, LON)));
  }

  @Test
  void precisionDefaultsToSeven() {
    assertEquals(Optional.of("t/" + "dpsbv1p".replaceAll("(?<=.)(?=.)", "/")),
        build("t/@", null, MessageTarget.in("dpsbv1p99")));
  }

  @Test
  void skippedWhenLocationIsMissing() {
    assertEquals(Optional.empty(), build("t/@", null, MessageTarget.UNKNOWN));
    assertEquals(Optional.empty(), build("t/@", null, MessageTarget.in(" ")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"t/{unknown}", "t/DDOT|Raven", "t/+", "t/#", "t//x", "/t", "t/", "", "a@"})
  void topicThatCannotBePublishedToIsSkipped(String topic) {
    assertEquals(Optional.empty(), build(topic, null, MessageTarget.at(LAT, LON)));
  }
}
