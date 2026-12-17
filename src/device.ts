import { DeviceIdentity, DevicePoolState, Env } from './types';
import { UpstreamClient, StatusError } from './client';

export const DEVICE_POOL_KEY = 'chatgpt_device_pool';
export const DEFAULT_POOL_SIZE = 1;
export const DEFAULT_MAX_DEVICE_USES = 10;
export const DEFAULT_L1_TTL_MS = 0;

/** Conservative local ceiling, not a claim about a provider's allowance. */
export function resolveMaxDeviceUses(env?: Env): number {
  const value = Number(env?.DEVICE_MAX_USES ?? DEFAULT_MAX_DEVICE_USES);
  return Number.isSafeInteger(value) && value > 0 ? value : DEFAULT_MAX_DEVICE_USES;
}

/** One configured identity. Never provision replacements to recover capacity. */
export class DeviceManager {
  private mutex: Promise<void> = Promise.resolve();
  constructor(_l1TtlMs = DEFAULT_L1_TTL_MS) {}
  clearCache(): void {}

  private async withLock<T>(fn: () => Promise<T>): Promise<T> {
    const previous = this.mutex;
    let release!: () => void;
    this.mutex = new Promise<void>((resolve) => { release = resolve; });
    await previous;
    try { return await fn(); } finally { release(); }
  }

  async getPool(env: Env): Promise<DevicePoolState> {
    if (!env.CHATGPT_KV || !env.DEVICE_ID?.trim()) {
      throw new StatusError('sentinel', 503, 'Persistent state and a stable DEVICE_ID are required');
    }
    const raw = await env.CHATGPT_KV.get(DEVICE_POOL_KEY, 'json') as DevicePoolState | null;
    if (raw === null) {
      return { devices: [{ id: env.DEVICE_ID.trim() }], lastUpdated: Date.now() };
    }
    if (!Array.isArray(raw.devices) || raw.devices.length !== 1 || raw.devices[0]?.id !== env.DEVICE_ID.trim()) {
      throw new StatusError('sentinel', 503, 'Stored identity mismatch; review legacy state without resetting allowances');
    }
    const device = raw.devices[0];
    if ((device.useCount !== undefined && (!Number.isSafeInteger(device.useCount) || device.useCount < 0)) ||
        (device.cooldownUntil !== undefined && (!Number.isFinite(device.cooldownUntil) || device.cooldownUntil < 0)) ||
        (device.blockedStatus !== undefined && ![401, 403, 429].includes(device.blockedStatus))) {
      throw new StatusError('sentinel', 503, 'Invalid persisted allowance state');
    }
    return raw;
  }

  async savePool(env: Env, state: DevicePoolState): Promise<void> {
    state.lastUpdated = Date.now();
    await env.CHATGPT_KV.put(DEVICE_POOL_KEY, JSON.stringify(state));
  }

  private recordError(device: DeviceIdentity, error: StatusError): void {
    // A later concurrent error must never clear a sticky restriction.
    if (device.blockedStatus && !device.cooldownUntil) return;
    device.blockedStatus = error.status;
    device.blockedReason = 'Upstream access or allowance restriction';
    if (error.status === 429 && error.retryAfter !== undefined && Number.isFinite(error.retryAfter) && error.retryAfter > 0) {
      device.cooldownUntil = Math.max(device.cooldownUntil ?? 0, Date.now() + error.retryAfter);
    } else {
      delete device.cooldownUntil;
    }
  }

  async getHealthyDevice(env: Env, client: UpstreamClient): Promise<DeviceIdentity> {
    return this.withLock(async () => {
      const state = await this.getPool(env);
      const device = state.devices[0];
      const now = Date.now();
      if (device.blockedStatus) {
        if (device.blockedStatus !== 429 || !device.cooldownUntil || device.cooldownUntil > now) {
          throw new StatusError('sentinel', device.blockedStatus, device.blockedReason ?? 'Connection blocked',
            device.cooldownUntil ? Math.max(0, device.cooldownUntil - now) : undefined);
        }
        delete device.blockedStatus;
        delete device.blockedReason;
        delete device.cooldownUntil;
      } else if (device.cooldownUntil && device.cooldownUntil > now) {
        throw new StatusError('sentinel', 429, 'Connection cooling down', device.cooldownUntil - now);
      }
      if ((device.useCount ?? 0) >= resolveMaxDeviceUses(env)) {
        throw new StatusError('sentinel', 429, 'Local request ceiling reached; no automatic allowance reset');
      }
      device.useCount = (device.useCount ?? 0) + 1;
      device.lastUsedAt = now;
      await this.savePool(env, state);
      if (!device.sentinelToken || !device.sentinelExpiry || device.sentinelExpiry <= now / 1000 + 60) {
        try {
          const { token, expiry } = await client.sentinel(device.id);
          device.sentinelToken = token;
          device.sentinelExpiry = expiry;
          await this.savePool(env, state);
        } catch (error) {
          if (error instanceof StatusError && [401, 403, 429].includes(error.status)) {
            this.recordError(device, error);
            await this.savePool(env, state);
          }
          throw error;
        }
      }
      return { ...device };
    });
  }

  /** model_limits or silent downgrade: block, do not replace or retry. */
  async retireDevice(env: Env, deviceId: string): Promise<boolean> {
    return this.withLock(async () => {
      const state = await this.getPool(env);
      if (state.devices[0].id !== deviceId) return false;
      this.recordError(state.devices[0], new StatusError('conversation', 429, 'Model limit or downgrade detected'));
      await this.savePool(env, state);
      return true;
    });
  }

  async reportCooldown(env: Env, deviceId: string, error: StatusError): Promise<void> {
    await this.withLock(async () => {
      const state = await this.getPool(env);
      if (state.devices[0].id !== deviceId) throw new Error('Identity mismatch');
      this.recordError(state.devices[0], error);
      await this.savePool(env, state);
    });
  }
}

export const deviceManager = new DeviceManager();
