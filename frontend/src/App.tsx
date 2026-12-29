import { Layout } from './components/Layout';
import { ToastProvider } from './components/ui';
import { useLocation } from './lib/router';
import { DeadLetters } from './pages/DeadLetters';
import { FailureLab } from './pages/FailureLab';
import { Inventory } from './pages/Inventory';
import { KafkaExplorer } from './pages/KafkaExplorer';
import { Orders } from './pages/Orders';
import { Overview } from './pages/Overview';
import { Payments } from './pages/Payments';

const ROUTES: Record<string, () => React.JSX.Element> = {
  '/': Overview,
  '/orders': Orders,
  '/inventory': Inventory,
  '/payments': Payments,
  '/kafka': KafkaExplorer,
  '/dead-letters': DeadLetters,
  '/lab': FailureLab,
};

export function App() {
  const { path } = useLocation();
  const Page = ROUTES[path.replace(/\/+$/, '') || '/'];
  return (
    <ToastProvider>
      <Layout path={path}>{Page ? <Page /> : <div className="py-20 text-center text-ink-2">Page not found</div>}</Layout>
    </ToastProvider>
  );
}
