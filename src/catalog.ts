import { Env } from './types';
import { UpstreamClient, StatusError } from './client';
import { DeviceManager, resolveMaxDeviceUses } from './device';

export const MODEL_CATALOG_KEY = 'chatgpt_model_catalog_v1';
export const DEFAULT_CATALOG_TTL_MS = 60 * 60 * 1000; // 1 hour

interface CachedCatalog {
  identityId: string;
  models: string[];
  fetchedAt: number; // ms epoch
}

let memCache: CachedCatalog | null = null;

export function clearCatalogCache(): void {
  memCache = null;
}

/**
 * Returns the anonymous upstream model catalog.
 * Priority: fresh upstream GET /backend-anon/models (KV + memory cached),
 * Upstream failures propagate; availability is never fabricated.
 * No name mapping is performed; slugs are returned verbatim.
 */
export async function getModelCatalog(env: Env, client: UpstreamClient): Promise<string[]> {
  const now = Date.now();
  const manager = new DeviceManager();
  const state = await manager.getPool(env);
  const identity = state.devices[0];
  if (identity.blockedStatus || (identity.cooldownUntil ?? 0) > now) {
    throw new StatusError('sentinel', identity.blockedStatus ?? 429, 'Connection restricted; model discovery stopped',
      identity.cooldownUntil ? Math.max(0, identity.cooldownUntil - now) : undefined);
  }
  if ((identity.useCount ?? 0) >= resolveMaxDeviceUses(env)) throw new StatusError('sentinel', 429, 'Local request ceiling reached');

  if (memCache?.identityId === identity.id && now - memCache.fetchedAt < DEFAULT_CATALOG_TTL_MS) {
    return [...memCache.models];
  }

  if (env.CHATGPT_KV) {
    try {
      const raw = await env.CHATGPT_KV.get(MODEL_CATALOG_KEY, 'json');
      if (
        raw &&
        typeof raw === 'object' &&
        (raw as any).identityId === identity.id &&
        Array.isArray((raw as any).models) &&
        (raw as any).models.length > 0 &&
        now - ((raw as any).fetchedAt || 0) < DEFAULT_CATALOG_TTL_MS
      ) {
        memCache = raw as CachedCatalog;
        return [...memCache.models];
      }
    } catch {
      // KV read failure: continue to live fetch
    }
  }

  try {
    const slugs = await client.models(identity.id);
    if (slugs.length > 0) {
      const catalog: CachedCatalog = { identityId: identity.id, models: slugs, fetchedAt: now };
      memCache = catalog;
      if (env.CHATGPT_KV) {
        try {
          await env.CHATGPT_KV.put(MODEL_CATALOG_KEY, JSON.stringify(catalog));
        } catch {
          // KV write failure: catalog still served from memory
        }
      }
      return [...slugs];
    }
  } catch (error) {
    if (error instanceof StatusError && [401, 403, 429].includes(error.status)) await manager.reportCooldown(env, identity.id, error);
    throw error;
  }

  throw new Error('Provider returned an empty model catalog');
}
