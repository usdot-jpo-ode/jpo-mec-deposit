package us.dot.its.jpo.ode.mec.deposit.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import us.dot.its.jpo.ode.mec.deposit.provider.MessageTopicsResponse.MessageTopic;
import us.dot.its.jpo.ode.mec.deposit.utils.mqtt.EtxMqttTopicBuilder;

class ProviderTopicBuilderTest {
  private static final double LAT = 42.3314;
  private static final double LON = -83.0458;

  private static Optional<String> build(String topic, MessageTarget target) {
    return build(topic, 7, target);
  }

  private static Optional<String> build(String topic, int precision, MessageTarget target) {
    return ProviderTopicBuilder.build(new MessageTopic("MAP", topic, "UNSIGNED_UPER", "BINARY"),
        target, precision);
  }

  @ParameterizedTest
  @CsvSource({"42.3314,-83.0458", "39.7,-105.2", "-33.86,151.2", "0,0"})
  void nmiTopicMatchesTheTopicUsedBefore(double lat, double lon) {
    String before =
        "v1/g32/" + EtxMqttTopicBuilder.getPubGeoHash(lat, lon, 7).replace("/-", "") + "/18";
    assertEquals(Optional.of(before),
        build("v1/g32/@/18", MessageTarget.at(lat, lon, "1")));
  }

  @Test
  void nmiTopicFromGeohash() {
    assertEquals(Optional.of("v1/g32/9/x/j/7/k/u/k/31"),
        build("v1/g32/@/31", MessageTarget.in("9xj7kukzz")));
    assertEquals(Optional.of("v1/g32/9/x/j/7/k/31"),
        build("v1/g32/@/31", MessageTarget.in("9xj7k")));
  }

  @Test
  void avTopicUsesSenderIdAndNeedsNoLocation() {
    assertEquals(Optional.of("MAP/unsigned/J2735/DDOT/2062"),
        build("MAP/unsigned/J2735/DDOT/{senderId}", MessageTarget.of("2062")));
  }

  @Test
  void precisionSetsTheGeohashLength() {
    assertEquals(Optional.of("t/d/p/s/b/x"),
        build("t/@/x", 4, MessageTarget.at(LAT, LON, null)));
  }

  @Test
  void skippedWhenLocationOrSenderIdIsMissing() {
    assertEquals(Optional.empty(), build("t/@", MessageTarget.of("5")));
    assertEquals(Optional.empty(), build("t/@", MessageTarget.in(" ")));
    assertEquals(Optional.empty(), build("t/{senderId}", MessageTarget.in("9xj7kuk")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"a/b", "+", "#", "", "a b"})
  void unsafeSenderIdIsSkipped(String senderId) {
    assertEquals(Optional.empty(), build("t/{senderId}", MessageTarget.of(senderId)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"t/{unknown}", "t/DDOT|Raven", "t/+", "t/#", "t//x", "/t", "t/", "", "a@"})
  void topicThatCannotBePublishedToIsSkipped(String topic) {
    assertEquals(Optional.empty(), build(topic, MessageTarget.at(LAT, LON, "1")));
  }
}
