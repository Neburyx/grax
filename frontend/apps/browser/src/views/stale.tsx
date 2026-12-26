/**
 * Said for as long as the page is open, once the server speaks another wire version. Nothing is
 * loaded again by itself, and the focus stays: what is on the page can still be read and copied.
 */
export function Stale() {
  return (
    <div className="stale" role="alert">
      <p id="stale">
        <strong>Reload this page.</strong> The server and this page speak different wire versions.
        Reloading clears the editor, the parameters, the results and the history of this page.
      </p>
      <button type="button" onClick={() => window.location.reload()}>
        Reload
      </button>
    </div>
  );
}
