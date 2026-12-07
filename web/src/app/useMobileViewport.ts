import { useEffect, useState } from 'react';

export function useMobileViewport() {
  const [mobile, setMobile] = useState(
    () => matchMedia('(max-width: 800px), (max-width: 950px) and (max-height: 500px)').matches,
  );
  useEffect(() => {
    const query = matchMedia('(max-width: 800px), (max-width: 950px) and (max-height: 500px)');
    const update = () => {
      setMobile(query.matches);
      document.documentElement.style.setProperty(
        '--viewport-height',
        `${window.visualViewport?.height ?? window.innerHeight}px`,
      );
    };
    query.addEventListener('change', update);
    window.visualViewport?.addEventListener('resize', update);
    window.addEventListener('resize', update);
    update();
    return () => {
      query.removeEventListener('change', update);
      window.visualViewport?.removeEventListener('resize', update);
      window.removeEventListener('resize', update);
    };
  }, []);
  return mobile;
}
