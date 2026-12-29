import type { AnchorHTMLAttributes } from 'react';
import { navigate } from '../lib/router';

export function Link({ href, ...props }: AnchorHTMLAttributes<HTMLAnchorElement> & { href: string }) {
  return (
    <a
      href={href}
      {...props}
      onClick={(e) => {
        props.onClick?.(e);
        if (e.defaultPrevented || e.metaKey || e.ctrlKey || e.shiftKey || e.button !== 0) return;
        e.preventDefault();
        navigate(href);
      }}
    />
  );
}

/** Link to an order's saga view on the Orders page. */
export function OrderLink({ id }: { id: string }) {
  return (
    <Link href={`/orders?order=${encodeURIComponent(id)}`} className="font-mono text-[12px] text-accent hover:underline">
      {id}
    </Link>
  );
}
