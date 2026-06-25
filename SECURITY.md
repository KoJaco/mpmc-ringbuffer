# Security Policy

## Supported Versions

Security fixes are provided for the latest tagged release on the default branch.

| Version | Supported |
| --- | --- |
| latest release | yes |
| older releases | no |

## Reporting a Vulnerability

If you believe you have found a security vulnerability, please report it
privately rather than opening a public GitHub issue.

Preferred contact:

- GitHub: [KoJaco](https://github.com/KoJaco) (use GitHub Security Advisories
  on this repository if available)
- Email: use the contact address associated with your GitHub account or the
  repository owner profile if you need a direct channel

Please include:

- A description of the issue and the suspected impact
- Steps to reproduce, including Go version and platform if relevant
- Any proof-of-concept code, if available

You can expect an initial response within 7 days. If the report is accepted,
we will work on a fix and coordinate disclosure timing with you.

## Scope

This policy covers the `ringbuffer` package and its published examples in this
repository. Issues in downstream applications that use this library are outside
scope unless they reveal a defect in this package itself.

## Out of Scope

The following are expected behaviors, not vulnerabilities:

- `TryEnqueue` returning `false` when the queue is full
- `TryDequeue` returning `false` when the queue is empty
- Head-of-line blocking when a goroutine is preempted after reserving a cursor position but before publishing its slot
- Non-linearizable `ApproxLen` and advisory `Monitor` readings under concurrent load
