import axios, { AxiosRequestConfig } from 'axios';
import { DEFAULT_CONNECTION_CONFIG, fetchLatestBaileysVersion, WAVersion } from 'baileys';

import { CacheService } from '../api/services/cache.service';
import { CacheEngine } from '../cache/cacheengine';
import { Baileys, configService } from '../config/env.config';

// Cache keys
const CACHE_KEY_WHATSAPP_WEB_VERSION = 'whatsapp_web_version';
const CACHE_KEY_BAILEYS_FALLBACK_VERSION = 'baileys_fallback_version';

// Cache TTL (1 hour in seconds)
const CACHE_TTL_SECONDS = 3600;

const MODULE_NAME = 'whatsapp-version';

// Every connection and the health check on GET / wait for this lookup. A cache or a site that is
// down must not hold them: in the worst case, two reads and two fetches, it answers in 7 s.
const CACHE_LIMIT_MS = 1000;
const FETCH_LIMIT_MS = 2500;

const withLimit = <T>(work: Promise<T>, ms: number): Promise<T | undefined> =>
  Promise.race([work, new Promise<undefined>((resolve) => setTimeout(resolve, ms))]);

// `isLatest` is false when the site did not answer and the version is the one bundled with Baileys.
// That one is not cached: it would hide the site's answer for an hour after it is back.
const fetchBaileysVersion = async () =>
  (await withLimit(fetchLatestBaileysVersion(), FETCH_LIMIT_MS)) ?? {
    version: DEFAULT_CONNECTION_CONFIG.version,
    isLatest: false,
  };

// Kept between calls: while Redis is down each new engine opens one more client that never closes
let defaultVersionCache: CacheService;

export const fetchLatestWaWebVersion = async (options: AxiosRequestConfig<{}>, cache?: CacheService) => {
  // Check if manual version is set via configuration
  const baileysConfig = configService.get<Baileys>('BAILEYS');
  const manualVersion = baileysConfig?.VERSION;

  if (manualVersion) {
    const versionParts = manualVersion.split('.').map(Number);
    if (versionParts.length === 3 && !versionParts.some(isNaN)) {
      return {
        version: versionParts as WAVersion,
        isLatest: false,
        isManual: true,
      };
    }
  }

  let versionCache = cache || null;

  if (!versionCache) {
    // Cache estático para versões do WhatsApp Web e fallback do Baileys (fallback se não for passado via parâmetro)
    defaultVersionCache ??= new CacheService(new CacheEngine(configService, MODULE_NAME).getEngine());
    versionCache = defaultVersionCache;
  }

  const readCache = (key: string) => withLimit(versionCache.get(key), CACHE_LIMIT_MS);

  // Check cache for WhatsApp Web version
  const cachedWaVersion = await readCache(CACHE_KEY_WHATSAPP_WEB_VERSION);
  if (cachedWaVersion) {
    return cachedWaVersion;
  }

  try {
    const { data } = await axios.get('https://web.whatsapp.com/sw.js', {
      ...options,
      responseType: 'json',
      signal: AbortSignal.timeout(FETCH_LIMIT_MS),
    });

    const regex = /\\?"client_revision\\?":\s*(\d+)/;
    const match = data.match(regex);

    if (!match?.[1]) {
      // Check cache for Baileys fallback version
      const cachedFallback = await readCache(CACHE_KEY_BAILEYS_FALLBACK_VERSION);
      if (cachedFallback) {
        return cachedFallback;
      }

      // Fetch and cache Baileys fallback version
      const baileysVersion = await fetchBaileysVersion();
      const fallbackVersion = {
        version: baileysVersion.version as WAVersion,
        isLatest: false,
        error: {
          message: 'Could not find client revision in the fetched content',
        },
      };

      if (baileysVersion.isLatest) {
        await versionCache.set(CACHE_KEY_BAILEYS_FALLBACK_VERSION, fallbackVersion, CACHE_TTL_SECONDS);
      }
      return fallbackVersion;
    }

    const clientRevision = match[1];

    const result = {
      version: [2, 3000, +clientRevision] as WAVersion,
      isLatest: true,
    };

    // Cache the successful result
    await versionCache.set(CACHE_KEY_WHATSAPP_WEB_VERSION, result, CACHE_TTL_SECONDS);

    return result;
  } catch (error) {
    // Check cache for Baileys fallback version
    const cachedFallback = await readCache(CACHE_KEY_BAILEYS_FALLBACK_VERSION);
    if (cachedFallback) {
      return cachedFallback;
    }

    // Fetch and cache Baileys fallback version
    const baileysVersion = await fetchBaileysVersion();
    const fallbackVersion = {
      version: baileysVersion.version as WAVersion,
      isLatest: false,
      error,
    };

    if (baileysVersion.isLatest) {
      await versionCache.set(CACHE_KEY_BAILEYS_FALLBACK_VERSION, fallbackVersion, CACHE_TTL_SECONDS);
    }
    return fallbackVersion;
  }
};
