import { Component, type ReactNode } from 'react';

/** What fails while the page is drawn leaves one plain sentence, with nothing of the error. */
export class Boundary extends Component<{ children: ReactNode }, { failed: boolean }> {
  override state = { failed: false };

  static getDerivedStateFromError() {
    return { failed: true };
  }

  override render() {
    if (!this.state.failed) return this.props.children;
    return (
      <p role="alert">
        The page stopped working. If a statement was running, check the data before you run it
        again. Reload the page.
      </p>
    );
  }
}
