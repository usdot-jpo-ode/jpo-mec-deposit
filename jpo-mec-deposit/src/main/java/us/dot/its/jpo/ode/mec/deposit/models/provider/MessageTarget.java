package us.dot.its.jpo.ode.mec.deposit.models.provider;

import org.springframework.lang.Nullable;

/**
 * One place a message is about. A message can have several, such as a MAP with several
 * intersections.
 *
 * @param latitude decimal degrees; null if unknown or if {@code geohash} is set
 * @param longitude decimal degrees; null if unknown or if {@code geohash} is set
 * @param mapDeploymentId stable database key for routed MAPs, zero for live data
 * @param geohash geohash to use instead of the coordinates
 */
public record MessageTarget(@Nullable Double latitude, @Nullable Double longitude,
    @Nullable String geohash, long mapDeploymentId) {

  /** A live target without a stored MAP deployment. */
  public MessageTarget(@Nullable Double latitude, @Nullable Double longitude,
      @Nullable String geohash) {
    this(latitude, longitude, geohash, 0L);
  }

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
