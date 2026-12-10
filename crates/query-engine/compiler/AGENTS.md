# Compiler Crate Guidelines

## Internal visibility containment

- Keep all Self-Managed / Dedicated internal visibility predicate construction,
  capability-bit mapping, and AST verification in
  `src/passes/internal_visibility.rs`.
- Do not reference `gl_path_visibility_dict` or `capability_mask` outside
  `crates/query-engine/compiler/src/passes/internal_visibility.rs`,
  `crates/orbit-migrations/src/internal_visibility.rs` (operational DDL), and
  `crates/orbit-server/src/active_schema.rs` (dictionary availability probe).
- Server callers (`orbit-server`) must use the exported helpers in
  `compiler::passes::internal_visibility` rather than formatting dictionary SQL
  directly.
- GitLab.com (`Realm::SaaS` / `DeploymentKind::Com`) must never activate
  internal visibility; keep its strict member-only `security` and
  `security_check` path untouched.
