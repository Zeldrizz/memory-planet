export type LocationFailure = 'permission_denied' | 'position_unavailable' | 'timeout';

// Cancellation fences late browser callbacks; it does not promise to cancel the
// device's underlying positioning operation (getCurrentPosition has no abort API).
export function requestPosition(
  geo: Pick<Geolocation, 'getCurrentPosition'>,
  success: (position: GeolocationPosition) => void,
  failure: (reason: LocationFailure) => void,
): () => void {
  let active = true;
  const finishError = (reason: LocationFailure) => {
    if (!active) {
      return;
    }
    active = false;
    clearTimeout(timer);
    failure(reason);
  };
  const timer = setTimeout(() => finishError('timeout'), 20000);
  try {
    geo.getCurrentPosition(
      (position) => {
        if (!active) {
          return;
        }
        const { longitude, latitude, accuracy } = position.coords;
        if (
          ![longitude, latitude, accuracy].every(Number.isFinite) ||
          Math.abs(longitude) > 180 ||
          Math.abs(latitude) > 90 ||
          accuracy < 0
        ) {
          finishError('position_unavailable');
          return;
        }
        active = false;
        clearTimeout(timer);
        success(position);
      },
      (error) =>
        finishError(
          error.code === 1
            ? 'permission_denied'
            : error.code === 3
              ? 'timeout'
              : 'position_unavailable',
        ),
      { enableHighAccuracy: true, timeout: 15000, maximumAge: 30000 },
    );
  } catch {
    finishError('position_unavailable');
  }
  return () => {
    active = false;
    clearTimeout(timer);
  };
}
