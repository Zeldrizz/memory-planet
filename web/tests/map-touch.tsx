// Mount the actual component without accounts, pins or network-dependent tiles.
// Observe its existing camera callback; no access to renderer/React internals.
import { useState } from 'react';
import { createRoot } from 'react-dom/client';
import 'maplibre-gl/dist/maplibre-gl.css';
import '../src/style.css';
import { Globe, type MapCommand } from '../src/map/Globe';
import type { MapConfig } from '../src/api/client';
import type { SearchFocus } from '../src/map/placeResults';

const config = (await (await fetch('/api/v1/map/config')).json()) as MapConfig;
const frames: SearchFocus[] = [];
function TouchHarness() {
  const [command, setCommand] = useState<MapCommand | null>(null);
  Object.assign(window, { mapTouch: { frames, navigate: setCommand } });
  return (
    <Globe
      config={config}
      cameraKey="map-touch-camera"
      command={command}
      pins={[]}
      pinsScope="touch-test"
      picking={false}
      onCamera={(camera) => frames.push(camera)}
      onViewport={() => {}}
      onMapMoveStart={() => {}}
      onPick={() => {}}
      onSelect={() => {}}
      onCluster={() => {}}
    />
  );
}
// Match a narrow phone's unobscured map area without resizing the desktop.
const style = document.createElement('style');
style.textContent = '.globe-stage { top: 124px; bottom: 80px; left: 0; }';
document.head.append(style);
createRoot(document.getElementById('root')!).render(<TouchHarness />);
