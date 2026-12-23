# Contributing to geoparquet-io

Thanks for contributing to geoparquet-io! Please also make sure to read our [AI policy](https://github.com/geoparquet/geoparquet-io/blob/main/AI_POLICY.md) and [code of conduct](https://github.com/geoparquet/geoparquet-io/blob/main/CODE_OF_CONDUCT.md). For setup, tests, and CI, see the [development guide](development.md).

We welcome AI-assisted contributions, but they must come from a responsible human being who has demonstrated an interest in the community. We prioritize community over code. First-time contributors need to show a sustained interest in the project, and an understanding of it, before we accept pull requests from them. We will close pull requests that do not appear to be made in good faith by someone who cares about the long-term maintainability of the project.

## Getting started

geoparquet-io aims to be a welcoming, inclusive community. New contributors are great! If you are new here, start in the [issues](https://github.com/geoparquet/geoparquet-io/issues): report a bug you hit, describe your use case, or join a discussion before you open a pull request.

### Proposing changes

Small changes like bug fixes from established contributors are generally accepted provided they pass CI and adversarial review, and a human maintainer has signed off on them. (Maintainers may self-merge.)

Substantive design discussions happen in GitHub issues. Large changes require an issue with a discussion before any code is committed to the codebase (a PR with an example implementation may help for clarification, but please make sure it deserves maintainer attention). Examples of large changes include:
- Refactoring thousands of lines of code
- Adding a command or command group
- Adding a runtime dependency

(If you are not sure if a change is large, it's probably large.)

When proposing a large change, open an issue that explains who needs the change, why, and what the current limitations are. Make sure to use the existing issue templates, and make sure to include a use case unless that's clearly not necessary. Proposed use cases should be closer to user stories (e.g., "A user wants to partition a national dataset by admin boundary") rather than a list of features (e.g., "It would be good if `gpio partition admin` had more options").

All pull requests must follow the [PR template requirements](https://github.com/geoparquet/geoparquet-io/blob/main/.github/pull_request_template.md).

### A note on AI bug reports/feature requests

Opening tickets has become incredibly cheap thanks to agents. Implementing those tickets has, too, for the same reason, which means that the bottleneck is now the time it takes for a maintainer to read your ticket, understand it, and hand it off to their own agent to implement. Sometimes this is appropriate, such as in the case of large changes (see above). But for small changes where the fix is pretty clear, we strongly prefer that established contributors accompany their tickets with a fix PR so that maintainers are not just spending all their time [being meat proxies](https://gruhn.me/blog/2026-08-03/). (For large fixes, too, we really appreciate contributors who are willing to handle the PR themselves once maintainers have signed off on the proposal.)

### Conventions

Commits must follow [Conventional Commits](https://www.conventionalcommits.org/). The pull request title becomes the changelog entry, so it must follow them too.

### Agents and code quality

Agents are great! We use them a lot to build geoparquet-io. But we still expect code to be good. So:
- We enforce strict [CI quality gates](development.md#how-the-ci-is-set-up-and-why). Make sure your PR passes these.
- Make sure your changes include thorough, meaningful tests.
- Update docs where needed (but avoid adding a bunch of AI slop to them).
- Actually test that your code does what it claims to do -- don't just trust an agent blindly.
- Run at least one or two adversarial review passes on your PR and push the relevant fixes.

Humans are always responsible for their contributions to geoparquet-io, even (and especially) when using agents. Contributors must be able to explain their contributions. See our [AI policy](https://github.com/geoparquet/geoparquet-io/blob/main/AI_POLICY.md) for more detail.

### Core vs. community tooling

geoparquet-io's goal is not to build comprehensive tooling for every possible use case. We distinguish between 1) core commands that we build and maintain because they serve what we consider general-purpose use cases, and 2) non-essential tooling that we are happy to see community members build and maintain, but that we do not have the bandwidth to maintain ourselves. (Discretion for what constitutes "core" tooling lies with the maintainers.) With that in mind, we will do our best to make the core tooling easy to extend and build on. Community tooling can add commands to `gpio` through the [plugin system](guide/plugins.md).

We may adopt some community plugins into core over time, at the discretion of the maintainers. If you are developing a plugin that you hope will eventually be promoted to core, we strongly encourage you to align it with the [development guide](development.md), which will make it easier to eventually integrate your code.

### Communication

Day-to-day communication happens in [GitHub issues](https://github.com/geoparquet/geoparquet-io/issues) and pull requests. Security issues should be reported privately per the [security policy](https://github.com/geoparquet/geoparquet-io/blob/main/SECURITY.md), never in a public issue.

The [code of conduct](https://github.com/geoparquet/geoparquet-io/blob/main/CODE_OF_CONDUCT.md) applies in all community spaces.

### Maintainer bandwidth

Please be respectful of [maintainers' time and attention](https://github.com/geoparquet/geoparquet-io/blob/main/AI_POLICY.md#distractive-contributions). geoparquet-io is led by a small core of maintainers. Generally, we try to respond to issues and PRs within a couple of days, but we can't always get to things immediately. If you think we've missed a message or forgotten something, feel free to leave a quick comment on the issue or PR, but avoid sending repeated follow-ups or contacting maintainers on platforms other than GitHub.

## Becoming a maintainer

Contributors can become maintainers by generally showing an interest in doing so; participating actively in issues and reviews; consistently contributing good, substantive code; and doing maintainer-y work such as reviewing PRs and updating docs and CI. Please open an issue if you're interested in being a maintainer on the project.

## License

By contributing, you agree that your contributions will be licensed under the Apache 2.0 License.
