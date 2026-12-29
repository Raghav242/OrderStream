import { afterEach, describe, expect, it, vi } from 'vitest';
import { api, ApiError } from './api';

const respond = (status: number, body: string, type = 'application/json') =>
  vi.spyOn(globalThis, 'fetch').mockResolvedValue(new Response(body, { status, headers: { 'content-type': type } }));

afterEach(() => vi.restoreAllMocks());

describe('api', () => {
  it('requests through the same-origin proxy and parses JSON', async () => {
    const fetch = respond(200, '{"PENDING":1,"CONFIRMED":2,"CANCELLED":3}');
    await expect(api.orderStats()).resolves.toEqual({ PENDING: 1, CONFIRMED: 2, CANCELLED: 3 });
    expect(fetch).toHaveBeenCalledWith('/api/order/orders/stats', expect.anything());
  });

  it('surfaces the backend message for rejected requests', async () => {
    respond(409, 'Order ORD-1 already exists', 'text/plain');
    const error = await api.createOrder({ orderId: 'ORD-1', product: 'Laptop', quantity: 1, amount: 1 }).catch((e) => e);
    expect(error).toBeInstanceOf(ApiError);
    expect(error.status).toBe(409);
    expect(error.message).toBe('Order ORD-1 already exists');
    expect(error.unavailable).toBe(false);
  });

  it('treats proxy errors and network failures as unavailable', async () => {
    respond(502, '<html>Bad Gateway</html>', 'text/html');
    expect((await api.orders().catch((e) => e)).unavailable).toBe(true);
    vi.spyOn(globalThis, 'fetch').mockRejectedValue(new TypeError('Failed to fetch'));
    expect((await api.orders().catch((e) => e)).unavailable).toBe(true);
  });

  it('reads a DOWN health status from a 503 actuator response', async () => {
    respond(503, '{"status":"DOWN"}');
    await expect(api.health('payment')).resolves.toEqual({ status: 'DOWN' });
  });

  it('encodes path segments', async () => {
    const fetch = respond(200, '[]');
    await api.events('inventory', 'A B/C');
    expect(fetch).toHaveBeenCalledWith('/api/inventory/events?limit=100&orderId=A%20B%2FC', expect.anything());
  });
});
