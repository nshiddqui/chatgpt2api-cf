import { beforeEach, describe, expect, it, vi } from 'vitest';
import { createApp } from './index';
import { clearCatalogCache } from './catalog';
import { DeviceManager } from './device';
import { StatusError, UpstreamClient } from './client';
import type { Env } from './types';

// Local injected responses validate gateway behavior only, never Free eligibility.
function setup() {
  const store = new Map<string, string>();
  const env = {
    API_KEYS: 'test-gateway-secret', UPSTREAM_AUTHORIZED: 'true', ZERO_EXTERNAL_AI_SPEND: 'true', DEVICE_ID: 'stable-test-id',
    CHATGPT_KV: {
      get: async (key: string) => store.has(key) ? JSON.parse(store.get(key)!) : null,
      put: async (key: string, value: string) => { store.set(key, value); },
    },
  } as unknown as Env;
  const client = new UpstreamClient('https://invalid.test');
  const sentinel = vi.spyOn(client, 'sentinel').mockResolvedValue({ token: 'test-token', expiry: Date.now() / 1000 + 600 });
  const prepare = vi.spyOn(client, 'prepare').mockResolvedValue('test-conduit');
  const conversation = vi.spyOn(client, 'conversation');
  const models = vi.spyOn(client, 'models').mockResolvedValue(['auto']);
  const app = createApp({ client, deviceManager: new DeviceManager() });
  const post = (body: Record<string, unknown> = {}) => app.request('/v1/chat/completions', {
    method: 'POST', headers: { Authorization: 'Bearer test-gateway-secret', 'Content-Type': 'application/json' },
    body: JSON.stringify({ model: 'auto', messages: [{ role: 'user', content: 'test' }], ...body }),
  }, env);
  return { app, env, client, post, sentinel, prepare, conversation, models };
}

describe('Gateway guardrails (no live network)', () => {
  beforeEach(() => { clearCatalogCache(); });

  it.each(['missing-secret', 'blank-secret', 'missing-authorization', 'spend-guard-off', 'missing-id', 'missing-storage'])('fails closed before provider access: %s', async (scenario) => {
    const s = setup();
    if (scenario === 'missing-secret') delete s.env.API_KEYS;
    if (scenario === 'blank-secret') s.env.API_KEYS = ' , ';
    if (scenario === 'missing-authorization') delete s.env.UPSTREAM_AUTHORIZED;
    if (scenario === 'spend-guard-off') s.env.ZERO_EXTERNAL_AI_SPEND = 'false';
    if (scenario === 'missing-id') delete s.env.DEVICE_ID;
    if (scenario === 'missing-storage') s.env.CHATGPT_KV = undefined as any;
    expect((await s.post()).status).toBe(503);
    expect(s.sentinel).not.toHaveBeenCalled();
    expect(s.models).not.toHaveBeenCalled();
    expect(s.prepare).not.toHaveBeenCalled();
  });

  it.each(['', 'Bearer wrong-secret'])('rejects missing or incorrect gateway authentication: %s', async (authorization) => {
    const s = setup();
    const res = await s.app.request('/v1/models', { headers: { Authorization: authorization } }, s.env);
    expect(res.status).toBe(401);
    expect(s.models).not.toHaveBeenCalled();
  });

  it.each([401, 403, 429])('does not retry or replace after provider status %s', async (status) => {
    const s = setup();
    s.conversation.mockRejectedValue(new StatusError('conversation', status, 'restricted', status === 429 ? 60_000 : undefined));
    const first = await s.post();
    expect(first.status).toBe(status);
    if (status === 429) expect(first.headers.get('Retry-After')).toBe('60');
    expect((await s.post()).status).toBe(status);
    expect(s.conversation).toHaveBeenCalledTimes(1);
    expect(s.prepare).toHaveBeenCalledTimes(1);
    expect(s.sentinel.mock.calls[0][0]).toBe(s.env.DEVICE_ID);
  });

  it.each([false, true])('returns refusals and empty replies without extra generation (stream=%s)', async (stream) => {
    for (const text of ['', 'I am unable to access this tool.', 'A plain reply instead of the required tool.']) {
      const s = setup();
      s.conversation.mockImplementation(async () => new Response(`data: ${JSON.stringify({ type: 'message_stream', message: { id: 'test', author: { role: 'assistant' }, content: { content_type: 'text', parts: [text] } } })}\n\n`, { headers: { 'Content-Type': 'text/event-stream' } }));
      const response = await s.post({ stream, tools: [{ type: 'function', function: { name: 'example', parameters: { type: 'object' } } }], tool_choice: 'required' });
      expect(response.status).toBe(200);
      await response.text();
      expect(s.conversation).toHaveBeenCalledTimes(1);
    }
  });

  it('does not retry an empty conduit token or start a conversation', async () => {
    const s = setup();
    s.prepare.mockRejectedValue(new Error('empty conduit_token (status="ok")'));
    expect((await s.post()).status).toBe(400);
    expect(s.prepare).toHaveBeenCalledTimes(1);
    expect(s.conversation).not.toHaveBeenCalled();
  });

  it('stops at the ceiling over HTTP without resetting or replacing identity', async () => {
    const s = setup();
    s.env.DEVICE_MAX_USES = '1';
    s.conversation.mockResolvedValue(new Response('data: [DONE]\n\n'));
    const first = await s.post();
    expect(first.status).toBe(200);
    expect(first.headers.get('x-device-id')).toBe(s.env.DEVICE_ID);
    expect((await s.post()).status).toBe(429);
    expect(s.conversation).toHaveBeenCalledTimes(1);
  });

  it('persists model discovery restrictions and does not fabricate fallback models', async () => {
    const s = setup();
    s.models.mockRejectedValue(new StatusError('sentinel', 429, 'limit', 60_000));
    const headers = { Authorization: 'Bearer test-gateway-secret' };
    for (let i = 0; i < 2; i++) {
      const res = await s.app.request('/v1/models', { headers }, s.env);
      expect(res.status).toBe(429);
      expect(res.headers.get('Retry-After')).toBe('60');
      expect((await res.json() as any).data).toBeUndefined();
    }
    expect(s.models).toHaveBeenCalledTimes(1);
    expect(s.models).toHaveBeenCalledWith(s.env.DEVICE_ID);
  });

  it('does not contact the provider through public health routes', async () => {
    const s = setup();
    for (const path of ['/', '/health', '/healthz']) expect((await s.app.request(path, {}, s.env)).status).toBe(200);
    expect(s.models).not.toHaveBeenCalled();
    expect(s.sentinel).not.toHaveBeenCalled();
  });
});
