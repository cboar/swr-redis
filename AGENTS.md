# AGENTS.md

## Design guidance

- Before changing cache behavior or stored formats, review the established decisions and trade-offs in [DECISIONS.md](DECISIONS.md).

## Runtime validation

- Rely on TypeScript's compile-time guarantees.
- At runtime boundaries, validate only constraints TypeScript cannot verify, such as numeric ranges and configuration limits.
- Avoid repeating checks already handled elsewhere, especially on hot paths.
- Trust internal structures and Redis cache envelopes without defensive shape checks.

## Comments

- Omit banner comments and section dividers such as `// Helpers` or `// Read path`.
- Keep inline comments short and reserve them for non-obvious details such as races, protocol constraints, or surprising decisions.

## Tests

- Put new tests in the file that owns the mechanism (see `tests/README.md`). Add tests only for behaviours a change introduces or alters, and vary an option (such as `failureStrategy` or `memory`) only where it changes the code path.
- Before adding a test, check the owning file for one that already exercises the same path, and extend its assertions instead of adding a variant.
- Don't test misuse TypeScript already rejects, or callbacks doing things real code wouldn't.
- Test one behaviour per test through the public API and `setup()` in `tests/helpers/setup.ts`. Import internals only to test that module's own contract, or inside helpers.
- Name a test by its condition and outcome, in lowercase and under 80 characters.
- Keep branching out of assertions. Loop over cases only when every case expects the same kind of outcome.
- Inject Redis faults and other processes' writes through `setup()`, and assert an observable effect of each fault. Model only faults real clients produce: async rejections, lost replies and pauses.
- Use mock timers instead of real sleeps. Assert exact times only for documented guarantees.
