package us.dot.its.jpo.ode.mec.deposit.provider;

import org.springframework.lang.Nullable;

/**
 * One place a message is about: where it is and which sender it belongs to. A message can have
 * several, such as a MAP with several intersections.
 *
 * @param latitude decimal degrees; null if unknown or if {@code geohash} is set
 * @param longitude decimal degrees; null if unknown or if {@code geohash} is set
 * @param geohash geohash to use instead of the coordinates
 * @param senderId ID for topics containing {@code {senderId}}, such as an intersection ID
 */
public record MessageTarget(@Nullable Double latitude, @Nullable Double longitude,
    @Nullable String geohash, @Nullable String senderId) {

  /** A target at known coordinates. */
  public static MessageTarget at(double latitude, double longitude, @Nullable String senderId) {
    return new MessageTarget(latitude, longitude, null, senderId);
  }

  /** A target in a geohash cell. */
  public static MessageTarget in(String geohash) {
    return new MessageTarget(null, null, geohash, null);
  }

  /** A target whose location is unknown. */
  public static MessageTarget of(String senderId) {
    return new MessageTarget(null, null, null, senderId);
  }
}
