import { StrictMode, lazy, Suspense } from 'react';
import { createRoot } from 'react-dom/client';
import { App } from './app/App';
import 'maplibre-gl/dist/maplibre-gl.css';
import '@fontsource/golos-text/400.css';
import '@fontsource/golos-text/500.css';
import '@fontsource/golos-text/600.css';
import '@fontsource/manrope/400.css';
import '@fontsource/manrope/500.css';
import '@fontsource/manrope/600.css';
import '@fontsource/manrope/800.css';
import './style.css';

const AdminApp = lazy(() => import('./features/admin/AdminApp'));

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <Suspense fallback={<p role="status">Memory Planet…</p>}>
      {window.location.pathname === '/admin' ? <AdminApp /> : <App />}
    </Suspense>
  </StrictMode>,
);
