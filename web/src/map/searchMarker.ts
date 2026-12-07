import { Marker, type Map as GlobeMap, type MapLibreEvent } from 'maplibre-gl';
import { t } from '../i18n/locale';

// A search destination is transient and never enters the memory collection.
// Only the flight that reveals it may move the camera without clearing it.
export class SearchPlaceMarker {
  private marker: Marker | null = null;
  private flightID: number | null = null;

  constructor(private map: GlobeMap) {
    map.on('movestart', this.cameraChanged);
    map.on('zoomstart', this.cameraChanged);
    map.on('rotatestart', this.cameraChanged);
    map.on('pitchstart', this.cameraChanged);
    map.on('resize', this.clear);
  }

  show(place: { lon: number; lat: number; label?: string }, flightID: number) {
    this.clear();
    this.flightID = flightID;
    const label = place.label || t('Найденное место');
    this.marker = new Marker({
      className: 'search-place-marker',
      color: '#6940db',
      scale: 1.2,
      opacityWhenCovered: 0,
    }).setLngLat([place.lon, place.lat]);
    const element = this.marker.getElement();
    element.setAttribute('role', 'img');
    element.setAttribute('aria-label', t('Найденное место') + ': ' + label);
    const caption = document.createElement('span');
    caption.className = 'search-place-marker-label';
    caption.textContent = label;
    element.append(caption);
    this.marker.addTo(this.map);
  }

  private cameraChanged = (event: MapLibreEvent) => {
    const ownFlight = 'memoryPlanetFlight' in event && event.memoryPlanetFlight === this.flightID;
    if (!ownFlight || ('originalEvent' in event && event.originalEvent)) {
      this.clear();
    }
  };

  clear = () => {
    this.marker?.remove();
    this.marker = null;
    this.flightID = null;
  };

  dispose() {
    this.clear();
    this.map.off('movestart', this.cameraChanged);
    this.map.off('zoomstart', this.cameraChanged);
    this.map.off('rotatestart', this.cameraChanged);
    this.map.off('pitchstart', this.cameraChanged);
    this.map.off('resize', this.clear);
  }
}
