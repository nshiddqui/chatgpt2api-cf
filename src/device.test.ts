import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { DeviceManager, DEVICE_POOL_KEY, resolveMaxDeviceUses } from './device';
import { StatusError, UpstreamClient } from './client';
import type { Env } from './types';

export function testState() {
  const store = new Map<string, string>();
  const env = {
    DEVICE_ID: 'stable-test-identity',
    DEVICE_MAX_USES: '10',
    CHATGPT_KV: {
      get: vi.fn(async (key: string) => store.has(key) ? JSON.parse(store.get(key)!) : null),
      put: vi.fn(async (key: string, value: string) => { store.set(key, value); }),
    },
  } as unknown as Env;
  const client = new UpstreamClient('https://invalid.test');
  vi.spyOn(client, 'sentinel').mockImplementation(async () => ({ token: 'test-token', expiry: Date.now() / 1000 + 600 }));
  return { store, env, client, manager: new DeviceManager() };
}

describe('Stable identity and allowance enforcement (local unit tests only)', () => {
  let state: ReturnType<typeof testState>;
  beforeEach(() => { vi.useFakeTimers(); state = testState(); });
  afterEach(() => { vi.useRealTimers(); });

  it('uses one identity even when legacy pool settings request more', async () => {
    state.env.DEVICE_POOL_SIZE = '9';
    for (let i = 0; i < 3; i++) expect((await state.manager.getHealthyDevice(state.env, state.client)).id).toBe(state.env.DEVICE_ID);
    expect((await state.manager.getPool(state.env)).devices).toHaveLength(1);
  });

  it('stops at the local ceiling across manager restarts without resetting uses', async () => {
    state.env.DEVICE_MAX_USES = '1';
    await state.manager.getHealthyDevice(state.env, state.client);
    await expect(new DeviceManager().getHealthyDevice(state.env, state.client)).rejects.toMatchObject({ status: 429 });
    expect((await state.manager.getPool(state.env)).devices[0]).toMatchObject({ id: state.env.DEVICE_ID, useCount: 1 });
  });

  it('honors a known reset and resumes only with the same identity', async () => {
    await state.manager.getHealthyDevice(state.env, state.client);
    await state.manager.reportCooldown(state.env, state.env.DEVICE_ID!, new StatusError('conversation', 429, 'limit', 60_000));
    await expect(new DeviceManager().getHealthyDevice(state.env, state.client)).rejects.toMatchObject({ status: 429, retryAfter: 60_000 });
    vi.advanceTimersByTime(60_001);
    expect((await new DeviceManager().getHealthyDevice(state.env, state.client)).id).toBe(state.env.DEVICE_ID);
    expect(state.client.sentinel).toHaveBeenCalledTimes(1);
  });

  it.each([401, 403, 429])('keeps an unknown-reset restriction sticky: %s', async (status) => {
    await state.manager.getHealthyDevice(state.env, state.client);
    await state.manager.reportCooldown(state.env, state.env.DEVICE_ID!, new StatusError('prepare', status, 'restricted'));
    vi.advanceTimersByTime(30 * 24 * 3600_000);
    await expect(new DeviceManager().getHealthyDevice(state.env, state.client)).rejects.toMatchObject({ status });
    expect(state.client.sentinel).toHaveBeenCalledTimes(1);
  });

  it('blocks model_limits without replacement', async () => {
    await state.manager.getHealthyDevice(state.env, state.client);
    await state.manager.retireDevice(state.env, state.env.DEVICE_ID!);
    await expect(state.manager.getHealthyDevice(state.env, state.client)).rejects.toMatchObject({ status: 429 });
    expect((await state.manager.getPool(state.env)).devices[0].id).toBe(state.env.DEVICE_ID);
  });

  it('persists sentinel access errors before returning them', async () => {
    vi.mocked(state.client.sentinel).mockRejectedValue(new StatusError('sentinel', 403, 'forbidden'));
    await expect(state.manager.getHealthyDevice(state.env, state.client)).rejects.toMatchObject({ status: 403 });
    await expect(new DeviceManager().getHealthyDevice(state.env, state.client)).rejects.toMatchObject({ status: 403 });
    expect(state.client.sentinel).toHaveBeenCalledTimes(1);
  });

  it.each(['missing-id', 'missing-kv', 'legacy-pool', 'changed-id', 'invalid-counter'])('fails closed on unsafe state: %s', async (scenario) => {
    if (scenario === 'missing-id') delete state.env.DEVICE_ID;
    if (scenario === 'missing-kv') state.env.CHATGPT_KV = undefined as any;
    if (scenario === 'legacy-pool') state.store.set(DEVICE_POOL_KEY, JSON.stringify({ devices: [{ id: 'old-1' }, { id: 'old-2' }] }));
    if (scenario === 'changed-id') state.store.set(DEVICE_POOL_KEY, JSON.stringify({ devices: [{ id: 'old' }] }));
    if (scenario === 'invalid-counter') state.store.set(DEVICE_POOL_KEY, JSON.stringify({ devices: [{ id: state.env.DEVICE_ID, useCount: -1 }] }));
    await expect(state.manager.getHealthyDevice(state.env, state.client)).rejects.toMatchObject({ status: 503 });
    expect(state.client.sentinel).not.toHaveBeenCalled();
  });

  it('does not contact upstream when persistence fails', async () => {
    vi.mocked(state.env.CHATGPT_KV.put).mockRejectedValue(new Error('storage down'));
    await expect(state.manager.getHealthyDevice(state.env, state.client)).rejects.toThrow('storage down');
    expect(state.client.sentinel).not.toHaveBeenCalled();
  });

  it('serializes reservations within one manager', async () => {
    state.env.DEVICE_MAX_USES = '1';
    const results = await Promise.allSettled([state.manager.getHealthyDevice(state.env, state.client), state.manager.getHealthyDevice(state.env, state.client)]);
    expect(results.map(r => r.status)).toEqual(['fulfilled', 'rejected']);
  });

  it.each(['NaN', '-1', '0', '1.5', '2garbage'])('uses a conservative ceiling for invalid config %s', (value) => {
    expect(resolveMaxDeviceUses({ DEVICE_MAX_USES: value } as Env)).toBe(10);
  });
});
