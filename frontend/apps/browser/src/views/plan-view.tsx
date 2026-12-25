/** A plan as its tree. Not drawn yet: the JSON view holds all of it. */
import type { Plan } from '@grax/wire';
import '../styles/plan.css';

export function PlanView({ id }: { id: number; plan: Plan }) {
  return (
    <section aria-label={`Plan of result ${id}`}>
      <p>The plan is not drawn yet. The JSON view holds all of it.</p>
    </section>
  );
}
