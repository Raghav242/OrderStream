import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it } from 'vitest';
import { ApiError } from '../lib/api';
import { buildSaga } from '../lib/saga';
import { SagaDiagram } from './SagaDiagram';
import { DataState } from './ui';

afterEach(cleanup);

const poll = <T,>(p: { data?: T; error?: unknown }) => ({ data: p.data, error: p.error, loading: false, reload: () => {} });

describe('DataState', () => {
  it('shows loading, unavailable, empty and data states', () => {
    const { rerender } = render(<DataState poll={poll<number[]>({})}>{() => 'data'}</DataState>);
    expect(screen.getByText('Loading')).toBeTruthy();

    rerender(<DataState poll={poll<number[]>({ error: new ApiError('Bad Gateway', 502) })}>{() => 'data'}</DataState>);
    expect(screen.getByText('Unavailable')).toBeTruthy();
    expect(screen.getByText('Service unavailable')).toBeTruthy();

    rerender(
      <DataState poll={poll({ data: [] as number[] })} isEmpty={(d) => d.length === 0} empty="No orders">
        {() => 'data'}
      </DataState>,
    );
    expect(screen.getByText('No orders')).toBeTruthy();

    rerender(<DataState poll={poll({ data: [1] })}>{(d) => `rows ${d.length}`}</DataState>);
    expect(screen.getByText('rows 1')).toBeTruthy();
  });
});

describe('SagaDiagram', () => {
  it('renders each event and shows record details on selection', () => {
    const steps = buildSaga({
      order: [
        { direction: 'PUBLISHED', eventId: 'a', eventType: 'OrderCreatedEvent', orderId: 'ORD-9', topic: 'orders.created', partition: 2, offset: 41, at: '2026-01-01T00:00:00Z' },
      ],
      inventory: [
        { direction: 'PUBLISHED', eventId: 'b', eventType: 'InventoryRejectedEvent', orderId: 'ORD-9', topic: 'inventory.rejected', partition: 2, offset: 3, at: '2026-01-01T00:00:01Z' },
      ],
    });
    render(<SagaDiagram steps={steps} />);
    expect(screen.getByRole('button', { name: 'OrderCreated event' })).toBeTruthy();
    expect(screen.getAllByText('inventory.rejected').length).toBe(1);

    act(() => fireEvent.click(screen.getByRole('button', { name: 'OrderCreated event' })));
    expect(screen.getByText('orders.created')).toBeTruthy();
    expect(screen.getByText('41')).toBeTruthy();
  });
});
