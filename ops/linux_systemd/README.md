# Linux systemd package

This directory is deliberately credential-free.  It renders a fixed paper-only
systemd contract; it never creates users, calls `systemctl`, copies runtime
state, reads an environment file, or enables a unit.

Use `python -m ops.linux_systemd.linux_systemd --help` from the repository root
to inspect the offline renderer and verifier.  The operator procedure is in
`docs/LINUX_SYSTEMD_MIGRATION.md`.
