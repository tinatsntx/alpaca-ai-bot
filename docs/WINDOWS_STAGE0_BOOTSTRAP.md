# Windows inline Stage-0 bootstrap

The Windows offline-image promoter and task installer are privileged scripts in
an ordinary development checkout. They must never be started elevated with
`-File`: PowerShell would parse and begin executing the path before either
script could authenticate itself.

`ops/autonomy/new_windows_stage0_command.ps1` is a non-privileged command
generator, not an execution trust root. Its output contains an inline loader,
the inline Stage-0 source as data, and the independently supplied SHA-256 of the
target script. The final elevated process executes only OS-owned `cmd.exe` and
Windows PowerShell binaries under System32. No repository generator or target
path is used as a `-File` execution source.

## Trust inputs

Before generating or running a command, obtain these values independently from
the reviewed successor release record (r24 or later):

- the exact SHA-256 of the target promoter or installer script;
- the expected `stage0_loader_template_sha256`;
- the expected `stage0_template_sha256`;
- the expected `native_source_sha256` (currently
  `2124c63479316d8794dd232075cd75d18d5c9478bd1d2369e6045cecbcb13a39`);
- either the configuration-specific `stage0_source_sha256` or the exact final
  `command_line` for the approved path, digest, and arguments;
- for promotion, the committed offline-manifest SHA-256;
- for installation, both the offline-manifest SHA-256 and the release-manifest
  SHA-256.

The target script identity must resolve to an exact local DOS-drive-rooted
`.ps1` path. UNC, device, ADS, and other remote or ambiguous path forms are
rejected by both the generator and the authenticated Stage-0 source.

The fixed release-manifest path is:

```text
<repository>\ops\autonomy\windows-release-source-manifest.json
```

Its schema is `AAB4_WINDOWS_RELEASE_SOURCE_V1`. Its canonical aggregate is the
ordinally sorted set of UTF-8 lines
`relative_path NUL role NUL size NUL sha256`, joined by LF without a trailing
LF. Permitted roles are `bootstrap`, `wrapper`, `application`, and
`research_binding`. A `research_binding` may name an ordinary public artifact
under `artifacts/research/`, or the one exact additive Phase 12 identity
`artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260824_r24.json`.
No other baseline artifact can be relabeled into that role. The r24 row's exact
size and SHA-256 are protected by the out-of-band digest of this release
manifest.

Do not obtain a target digest by hashing the mutable script immediately before
the same elevated invocation. That reproduces the race this boundary closes.
Do not trust any digest solely because this mutable generator printed it.
Authenticate the values above, or the exact final command, through the r24
release record or another independent channel before elevation.

## PowerShell language-policy requirement

The current promoter and installer require a genuine `FullLanguage` Windows
PowerShell process. The tiny inline loader checks `LanguageMode` as its first
operation. If application control supplies `ConstrainedLanguage`, it exits with
code `1` and `AAB4_STAGE0_FULL_LANGUAGE_REQUIRED` before Base64 decoding,
hashing, temporary-directory creation, `Add-Type`, target opening, or target
execution. The Stage-0 source repeats the same first-operation gate as defense
in depth.

Do not clear a lockdown variable, request a FullLanguage runspace from a custom
host, or otherwise bypass WDAC/AppLocker policy. A machine that intentionally
enforces CLM needs an independently signed and application-control-approved
native launcher or publisher-signed privileged-script chain. None is supplied
by this repository, so promotion and installation remain fail-closed there.

## Generate the promoter command

Run the generator without elevation:

```powershell
$arguments = @(
    '-AcquisitionRoot', 'C:\path\to\prepared-cp312-acquisition',
    '-CommittedManifestPath',
        'C:\path\to\repository\ops\autonomy\windows-cp312-offline-runtime-manifest.json',
    '-OfflineManifestSha256', '<independently-reviewed-offline-manifest-sha256>',
    '-ScheduledPrincipalSid', '<scheduled-task-user-sid>'
)
$contract = & .\ops\autonomy\new_windows_stage0_command.ps1 `
    -TargetScriptPath .\ops\autonomy\promote_windows_cp312_offline_image.ps1 `
    -TargetScriptSha256 '<independently-reviewed-promoter-script-sha256>' `
    -TargetArguments $arguments | ConvertFrom-Json
```

## Generate the installer command

All three installer trust values are mandatory and are passed as exact named
value pairs:

```powershell
$releaseManifest =
    'C:\path\to\repository\ops\autonomy\windows-release-source-manifest.json'
$arguments = @(
    '-RepositoryRoot', 'C:\path\to\repository',
    '-OfflineManifestSha256', '<independently-reviewed-offline-manifest-sha256>',
    '-ReleaseManifestPath', $releaseManifest,
    '-ReleaseManifestSha256', '<independently-reviewed-release-manifest-sha256>'
)
$contract = & .\ops\autonomy\new_windows_stage0_command.ps1 `
    -TargetScriptPath .\ops\autonomy\install_windows_tasks.ps1 `
    -TargetScriptSha256 '<independently-reviewed-installer-script-sha256>' `
    -TargetArguments $arguments | ConvertFrom-Json
```

Compare the target, loader-template, Stage-0-template, native-source, and
configuration-specific Stage-0 digests in `$contract` with the independent
release record (or compare the exact final command). Then run only
the exact text value of `$contract.command_line`: copy the authenticated text
and paste it as the command in a fresh elevated, no-profile Windows PowerShell
prompt. Do not pipe generator output into execution, use `-File`, or evaluate
the mutable generator from the elevated prompt. The command line places the full Stage-0
source in an environment value, launches OS-owned `cmd.exe`, clears PowerShell,
CLR, Python, module, temporary-directory, and executable-search injection
variables, and launches the exact System32 Windows PowerShell. A compact inline
loader hashes the untrusted environment bytes before compiling them.

The loader then:

1. creates a fresh administrator-only compiler scratch directory outside
   ProgramData;
2. opens the target once using `OPEN_REPARSE_POINT` and read-only sharing;
3. rejects a directory, reparse point, extra hard link, escaped final path,
   oversized file, hash mismatch, invalid UTF-8, or parse error;
4. parses the exact held bytes with the authenticated target path as their file
   identity, preserving `$PSScriptRoot` and `$PSCommandPath`;
5. passes only validated named value pairs; and
6. keeps the original no-write/delete-share handle open until target completion.

Before target authentication succeeds, Stage-0 may create only its fresh
compiler scratch directory. It does not mutate ProgramData, tasks, repository
state, credentials, runtime databases, or broker state. The scratch directory
is removed in `finally`. Stage-0 grants no elevation; the operator must provide
the already-elevated shell and each privileged target retains its own
Administrator check.

The generator's `command_line` is the operator-facing one-line command.
`trusted_powershell_path`, `powershell_argument_list`, and the sanitized
environment fields exist only for deterministic regression testing of the same
inline loader without elevation.
