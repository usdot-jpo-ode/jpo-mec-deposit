package us.dot.its.jpo.ode.mec.deposit.models.provider;

import org.springframework.lang.Nullable;

/**
 * One place a message is about. A message can have several, such as a MAP with several
 * intersections.
 *
 * @param latitude decimal degrees; null if unknown or if {@code geohash} is set
 * @param longitude decimal degrees; null if unknown or if {@code geohash} is set
 * @param geohash geohash to use instead of the coordinates
 */
public record MessageTarget(@Nullable Double latitude, @Nullable Double longitude,
    @Nullable String geohash) {

  /** A target whose location is unknown. */
  public static final MessageTarget UNKNOWN = new MessageTarget(null, null, null);

  /** A target at known coordinates. */
  public static MessageTarget at(double latitude, double longitude) {
    return new MessageTarget(latitude, longitude, null);
  }

  /** A target in a geohash cell. */
  public static MessageTarget in(String geohash) {
    return new MessageTarget(null, null, geohash);
  }
}
