// The spec's backlog, as PACO would hold it. Each one runs as its own agent session on its own branch.
export interface SpecTask {
  readonly key: string;
  readonly title: string;
  readonly instruction: string;
}

export const SPEC = { name: 'Orders service', repo: 'demo', verify: ['python -m pytest -q'] } as const;

export const SPEC_TASKS: readonly SpecTask[] = [
  {
    key: 'orders-model', title: 'Order model and totals',
    instruction: 'Add an orders module with an Order dataclass and a function that totals its line items, plus a pytest test for it. Run the tests.',
  },
  {
    key: 'refunds', title: 'Refunds',
    instruction: 'Add a refunds module with refund(order, amount) that never refunds more than the order total, plus pytest tests. Run the tests.',
  },
  {
    key: 'invoice-csv', title: 'CSV invoice lines',
    instruction: 'Add a function that renders an order as CSV invoice lines, plus a pytest test. Run the tests.',
  },
];

/** A custom task's key, in the task keys' pattern [a-z0-9][a-z0-9-]{0,62}. */
export function customKey(instruction: string, nonce: string): string {
  const slug = instruction.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 40).replace(/-+$/, '');
  return `custom-${slug || 'task'}-${nonce.slice(0, 6)}`;
}
