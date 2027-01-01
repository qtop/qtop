# qtop threat model

What qtop protects, where untrusted data enters, what stops each threat and what is left.
The controls themselves are described, with their tests, in
[secure-coding-pyscg.md](secure-coding-pyscg.md), [mcp.md](../mcp.md#privacy-and-security) and
[supply-chain-sbom.md](supply-chain-sbom.md); this page only connects them. Revisit it with
the security review before a release ([SECURITY.md](../../SECURITY.md#security-review-before-a-release))
whenever a change adds an input, an output or a way to run code.

## What qtop is

A read-only monitor: it runs the scheduler's query commands with the privileges of whoever
starts it, and prints, exports or serves what they return. It is not a daemon or a
multi-user service and changes nothing on the cluster. It opens no network port, except
for the experimental web view: that starts only when `-B` and `-e` are both given, and
listens on this machine alone unless configured otherwise. qtop has no runtime
dependencies beyond the Python standard library.

## Assets

- **Cluster data:** user names, job names and IDs, node and queue names. Personal data at
  most sites, and the job names are typed by users.
- **The operator's account:** the files qtop writes (save path, logs, exports) and the
  commands it runs as that user.
- **The released package:** that what users install from PyPI is what this repository built.

## Threats and controls

| Threat | Entry point | Controls | Left over |
|---|---|---|---|
| Hostile scheduler output: terminal escapes in a job name, XML entities, huge or deeply nested input | Every backend's parser | Control characters escaped for display and logs; XML DTDs rejected; size, nesting and expansion limits; parsed records validated | Limits apply per operation, not to the whole process: input made by hand can still be slow to read |
| Command injection | Live collection, account lookups | Commands run from argument lists, never a shell; deadlines and output caps | `PATH` and the scheduler's own programs must be trusted |
| Code in configuration | `qtopconf.yaml`, `-o` | A limited YAML parser using `ast.literal_eval`; `-o` accepts known keys only; lambda remappings refused | Configuration files are trusted like a shell profile: they choose the commands run |
| A crafted saved state or support archive | `-R` replay, sample archives, `python -m qtop_py.audit` | Read in place, never extracted; member, size and nesting limits; state validated; lookup commands from an imported file disabled | A valid but misleading state renders as given; the audit report's hashes show changes, not authorship |
| Writing through links or into shared directories | Save path, logs | Private directories (`0700`) and logs (`0600`), opened without following links and owned by the user | Not every later path operation is proven race-free |
| Leaking identities when sharing | `-A` captures, exports, MCP | `-A` masks users, jobs, nodes and queues and drops unapproved fields | Masking is not unlinkable: topology and counts can identify a site; plain logs keep real names |
| An AI assistant made to run something | `qtop mcp serve`, in the package qtop-mcp | Fixed command line; tool arguments only filter collected data and never reach a command; stdio only | Job names reach the model as text, so prompt injection through them is the assistant's to resist |
| Cluster data read through the web view, from the network or by a hostile page in the user's browser | `-B -e` (experimental, off by default) | Bound to `127.0.0.1` by default; a fixed list of paths; foreign `Host` names refused; a warning at startup when opened to a network; `experimental_web_public` serves only what names nobody | No login or TLS: other users of the same machine can read it, which matters on a login node whose scheduler hides jobs between users |
| Untrusted code loaded as a backend or command | `qtop.backends` and `qtop.commands` entry points, `qtop mcp --mcp-path`, the import path | Only installed packages register them; a path counts only when typed; `mcp` is the only command name looked up, and only when typed; the `qtop` launcher runs Python with `-I` | Installing such a package trusts it fully; `python -m qtop_py.qtop` keeps normal imports |
| A tampered release | Build, PyPI | Pinned CI tools and actions; provenance and SBOM attestations; Trusted Publishing; the release check installs only the wheel its run built | Users must run `gh attestation verify` themselves; GitLab provenance is unsigned |

## Out of scope

- Slow or failing reads of input that no known scheduler version produces: ordinary bugs, fixed when
  that does not slow down normal input
  ([SECURITY.md](../../SECURITY.md#slow-or-failing-on-unusual-input)). Input that runs code, writes files
  or reveals masked names stays in scope, however it was made.
- Who may see which jobs: qtop shows what the scheduler shows the user running it.
- Load on the scheduler: polling is bounded by the watch interval and command deadlines, but
  a site decides how often qtop may run.
- Multi-tenant or networked deployments of the experimental web view: for a shared view,
  export Prometheus metrics instead.
