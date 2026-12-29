import { expect, test, type Page } from '@playwright/test';

const uid = () => Math.random().toString(36).slice(2, 8).toUpperCase();

// A dedicated product keeps the tests independent of the stock left in the seeded products.
// Experiments pick the best-stocked product, which is this one.
const PRODUCT = 'E2E-Widget';

test.beforeAll(async ({ request }) => {
  const response = await request.put(`/api/inventory/inventory/${PRODUCT}`, { data: { available: 1000 } });
  expect(response.ok()).toBe(true);
});

/** Fails the test on uncaught page errors. */
function watchErrors(page: Page) {
  const errors: string[] = [];
  page.on('pageerror', (e) => errors.push(e.message));
  return errors;
}

test.describe('navigation and live data', () => {
  test('every page loads from the sidebar without errors', async ({ page }) => {
    const errors = watchErrors(page);
    await page.goto('/');
    const nav = page.getByRole('navigation', { name: 'Main' });
    for (const name of ['Orders', 'Inventory', 'Payments', 'Kafka Explorer', 'Dead Letters', 'Failure Lab', 'Overview']) {
      await nav.getByRole('link', { name }).click();
      await expect(page.getByRole('heading', { level: 1, name })).toBeVisible();
      await expect(page.getByRole('alert')).toHaveCount(0);
    }
    expect(errors).toEqual([]);
  });

  test('overview shows the real order counts and healthy infrastructure', async ({ page, request }) => {
    await page.goto('/');
    const stats = await (await request.get('/api/order/orders/stats')).json();
    const total = stats.PENDING + stats.CONFIRMED + stats.CANCELLED;
    // Counts may grow while the page polls; the page value is at least the API value read before it.
    const metric = page.getByRole('group', { name: 'Orders' }).locator('[data-metric-value]');
    await expect.poll(async () => Number((await metric.innerText()).replace(/\D/g, '') || -1)).toBeGreaterThanOrEqual(total);
    await expect(page.getByText('UP', { exact: true })).toHaveCount(4);
    await expect(page.getByText('3/3 online')).toBeVisible();
    await expect(page.locator('svg.recharts-surface').first()).toBeVisible();
  });

  test('kafka explorer shows three brokers and partition replicas', async ({ page }) => {
    await page.goto('/kafka');
    await expect(page.getByText('Online', { exact: true })).toHaveCount(3);
    await page.getByRole('row', { name: /orders\.created/ }).click();
    const partitions = page.locator('table table tbody tr');
    await expect(partitions).toHaveCount(3);
    await expect(partitions.first().locator('span[title^="Broker"]')).toHaveCount(3);
    await page.getByRole('tab', { name: /Consumer groups/ }).click();
    await expect(page.getByRole('row', { name: /inventory-group/ })).toContainText('stable');
  });

  test('theme and sidebar state persist across reloads', async ({ page }) => {
    await page.goto('/');
    const dark = await page.evaluate(() => document.documentElement.classList.contains('dark'));
    await page.getByRole('button', { name: dark ? 'Switch to light mode' : 'Switch to dark mode' }).click();
    await page.getByRole('button', { name: 'Collapse sidebar' }).click();
    await page.reload();
    expect(await page.evaluate(() => document.documentElement.classList.contains('dark'))).toBe(!dark);
    await expect(page.getByRole('button', { name: 'Expand sidebar' })).toBeVisible();
    await page.getByRole('button', { name: 'Expand sidebar' }).click();
  });
});

test.describe('orders', () => {
  test('creates an order and shows its saga flow with record positions', async ({ page }) => {
    const orderId = `E2E-${uid()}`;
    await page.goto('/orders');
    await page.getByRole('button', { name: 'New order' }).click();
    const dialog = page.getByRole('dialog', { name: 'New order' });
    await dialog.getByLabel(/Order ID/).fill(orderId);
    await dialog.getByLabel('Product').selectOption(PRODUCT);
    await dialog.getByLabel(/^Amount/).fill('25');
    await dialog.getByRole('button', { name: 'Create order' }).click();

    const drawer = page.getByRole('dialog').filter({ hasText: orderId });
    await expect(drawer.getByText('Confirmed').first()).toBeVisible({ timeout: 30_000 });
    for (const event of ['OrderCreated', 'InventoryReserved', 'PaymentCompleted', 'OrderConfirmed']) {
      await expect(drawer.getByRole('button', { name: `${event} event` })).toBeVisible();
    }
    await drawer.getByRole('button', { name: 'OrderCreated event' }).click();
    await expect(drawer.getByText('orders.created', { exact: true })).toBeVisible();

    await drawer.getByRole('tab', { name: 'Records' }).click();
    await expect(drawer.locator('tbody tr')).toHaveCount(4);
    await page.keyboard.press('Escape');
    await expect(page.getByRole('row', { name: new RegExp(orderId) })).toContainText('Confirmed');
  });

  test('rejects a duplicate order ID with the backend message', async ({ page, request }) => {
    const orderId = `E2E-${uid()}`;
    await request.post('/api/order/orders', { data: { orderId, product: PRODUCT, quantity: 1, amount: 5 } });
    await page.goto('/orders');
    await page.getByRole('button', { name: 'New order' }).click();
    const dialog = page.getByRole('dialog', { name: 'New order' });
    await dialog.getByLabel(/Order ID/).fill(orderId);
    await dialog.getByRole('button', { name: 'Create order' }).click();
    await expect(page.getByText(`Order ${orderId} already exists`)).toBeVisible();
  });

  test('bulk-creates orders and filters by status', async ({ page }) => {
    const prefix = `E2EB${uid().slice(0, 3)}`;
    await page.goto('/orders');
    await page.getByRole('button', { name: 'New order' }).click();
    const dialog = page.getByRole('dialog', { name: 'New order' });
    await dialog.getByRole('radio', { name: 'Bulk' }).click();
    await dialog.getByLabel('Count').fill('5');
    await dialog.getByLabel('Product').selectOption(PRODUCT);
    await dialog.getByLabel('Amount each').fill('15');
    await dialog.getByRole('button', { name: 'Advanced' }).click();
    await dialog.getByLabel('ID prefix').fill(prefix);
    await dialog.getByRole('button', { name: 'Create 5 orders' }).click();
    await expect(dialog.getByText('5 created')).toBeVisible();
    await dialog.getByRole('button', { name: 'Close' }).first().click();

    await page.getByLabel('Filter orders').fill(prefix);
    await expect(page.locator('tbody tr')).toHaveCount(5);
    await page.getByRole('radio', { name: /Confirmed/ }).click();
    await expect(page.locator('tbody tr')).toHaveCount(5, { timeout: 30_000 });
    await expect(page).toHaveURL(/status=CONFIRMED/);
  });
});

test.describe('inventory and payments', () => {
  test('updates stock through the modal', async ({ page, request }) => {
    const { stock } = await (await request.get('/api/inventory/inventory')).json();
    const current = stock.Headphones as number;
    await page.goto('/inventory');
    await page.getByRole('button', { name: 'Edit Headphones stock' }).click();
    const dialog = page.getByRole('dialog');
    await dialog.getByLabel('Available units').fill(String(current + 1));
    await dialog.getByRole('button', { name: 'Save' }).click();
    await expect(page.getByText(`Headphones stock set to ${current + 1}`)).toBeVisible();
    // Restore the original level.
    await request.put('/api/inventory/inventory/Headphones', { data: { available: current } });
  });

  test('lists payments with expandable details', async ({ page }) => {
    await page.goto('/payments');
    const first = page.locator('tbody tr').first();
    await first.click();
    await expect(page.getByText('Payment ID')).toBeVisible();
  });
});

test.describe('failure lab', () => {
  for (const name of [
    'Successful order',
    'Inventory rejection',
    'Payment failure and compensation',
    'Duplicate delivery',
    'Transient failure and retries',
    'Dead letter and recovery',
  ]) {
    test(`experiment: ${name}`, async ({ page }) => {
      await page.goto('/lab');
      const row = page.locator('div.flex.items-center.gap-3').filter({ hasText: name });
      await row.getByRole('button', { name: 'Run' }).click();
      const state = page.locator('[data-run-state]');
      await expect(state).not.toHaveAttribute('data-run-state', 'running', { timeout: 90_000 });
      const failed = await page.locator('ol li').filter({ has: page.locator('.text-critical-ink') }).allInnerTexts();
      expect(failed, failed.join('\n')).toEqual([]);
      await expect(state).toHaveAttribute('data-run-state', 'passed');
    });
  }

  test('adds and removes a failure rule', async ({ page }) => {
    const orderId = `E2E-RULE-${uid()}`;
    await page.goto('/lab');
    await page.getByRole('button', { name: 'Add rule' }).click();
    const dialog = page.getByRole('dialog', { name: 'Add failure rule' });
    await dialog.getByLabel('Service').selectOption('inventory');
    await dialog.getByLabel(/Order ID/).fill(orderId);
    await dialog.getByRole('radio', { name: 'Permanent' }).click();
    await dialog.getByRole('button', { name: 'Add rule' }).click();
    const row = page.getByRole('row', { name: new RegExp(orderId) });
    await expect(row).toContainText('Permanent');
    await row.getByRole('button', { name: `Remove rule for ${orderId}` }).click();
    await expect(row).toHaveCount(0);
  });
});

test.describe('dead letters', () => {
  test('inspects a dead letter and replays it from the UI', async ({ page, request }) => {
    const orderId = `E2E-DLT-${uid()}`;
    await request.put(`/api/payment/simulations/failures/${orderId}`, { data: { mode: 'PERMANENT' } });
    await request.post('/api/order/orders', { data: { orderId, product: PRODUCT, quantity: 1, amount: 10 } });

    await page.goto('/dead-letters');
    await page.getByRole('row', { name: /Payment\s+inventory\.reserved/ }).click();
    const letter = page.getByRole('row', { name: new RegExp(orderId) });
    await expect(letter).toBeVisible({ timeout: 30_000 });
    await letter.click();
    await expect(page.getByText('PermanentEventException').first()).toBeVisible();
    await expect(page.locator('pre')).toContainText(`"orderId": "${orderId}"`);

    await request.delete(`/api/payment/simulations/failures/${orderId}`);
    await letter.getByRole('button', { name: 'Replay' }).click();
    await page.getByRole('dialog').getByRole('button', { name: 'Replay' }).click();
    await expect(page.getByText('1 replayed')).toBeVisible();
    await expect(async () => {
      const order = await (await request.get(`/api/order/orders/${orderId}`)).json();
      expect(order.status).toBe('CONFIRMED');
    }).toPass({ timeout: 30_000 });
  });
});

test.describe('proxy', () => {
  test('exposes only application endpoints and read-only queries', async ({ request }) => {
    expect((await request.get('/api/order/actuator/health')).status()).toBe(200);
    expect((await request.get('/api/order/actuator/env')).status()).toBe(404);
    expect((await request.get('/api/order/actuator/prometheus')).status()).toBe(404);
    expect((await request.get('/api/prometheus/query?query=up')).status()).toBe(200);
    expect((await request.post('/api/prometheus/query?query=up')).status()).toBe(403);
    expect((await request.get('/api/prometheus/admin/tsdb/snapshot')).status()).toBe(404);
    expect((await request.get('/api/unknown/orders')).status()).toBe(404);
  });
});
