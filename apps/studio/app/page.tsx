import { Studio } from "./studio";

export default function Page() {
  return (
    <>
      <header className="bar">
        <a className="brand" href="https://crukx.dev">
          Crukx <span>Studio</span>
        </a>
        <a href="https://github.com/Crukx-dev/crukx">Source on GitHub</a>
      </header>
      <main>
        <section className="intro">
          <h1>
            Stop a story halfway.
            <br />
            <em>Keep what it wrote.</em>
          </h1>
          <p>
            Four AI calls write a short story. Interrupt it, then resume:
            finished steps come back from the database instead of being
            generated again. Change the ending and only the last call runs.
          </p>
        </section>
        <Studio />
      </main>
      <footer>
        <p>
          Times, tokens and costs are reported by the model provider and the
          server clock for your own runs. Runs are private to this browser and
          deleted after two days without use.
        </p>
        <code>npx crukx init</code>
      </footer>
    </>
  );
}
