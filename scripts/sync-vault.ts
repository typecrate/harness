// The standalone-start pre-step for the harness's one vault scope.
//
// `config/vault/generated/services-exa.json` is generated and git-ignored. This
// script refreshes it before Cargo so a changed key cannot survive until the
// next compilation. A checkout without `config/vault` takes the soft skip; the
// Rust runtime then reports search as unconfigured rather than crashing a CI
// build. A present vault with a failed export is fatal: Cargo must not start on
// a stale artifact.

import { spawnSync } from 'node:child_process';
import { statSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

export const CONSUMER = 'services-exa';
export const REGENERATION_COMMAND =
    'yarn workspace @config/vault export -- --consumer services-exa';

const here = dirname(fileURLToPath(import.meta.url));
const packageDir = resolve(here, '..');
const repoRoot = resolve(packageDir, '../../..');
const vaultPackageDir = join(repoRoot, 'config', 'vault');

const isFile = (path: string): boolean => {
    try {
        return statSync(path).isFile();
    } catch {
        return false;
    }
};

export const syncVault = (): number => {
    if (!isFile(join(vaultPackageDir, 'package.json'))) {
        console.log(
            `[typecrate-harness:vault] no config/vault toolchain under ${repoRoot}; cargo proceeds and search fails closed until an explicit export exists`
        );
        return 0;
    }

    // The outer package script already runs under the package manager. Reuse its
    // executable so `workspace @config/vault export ...` is the same command the
    // docs and Rust refusal print, without spawning a shell.
    const command = process.env.npm_execpath || 'yarn';
    const result = spawnSync(command, [
        'workspace',
        '@config/vault',
        'export',
        '--',
        '--consumer',
        CONSUMER,
    ], {
        cwd: repoRoot,
        stdio: 'inherit',
        shell: command === 'yarn' && process.platform === 'win32',
    });

    if (result.error) {
        console.error(`[typecrate-harness:vault] export failed: ${String(result.error.message)}`);
        return 1;
    }

    const code = result.status ?? 1;

    if (code !== 0) {
        console.error(
            `[typecrate-harness:vault] export exited ${code}; refusing cargo on a possibly stale artifact. Regenerate with \`${REGENERATION_COMMAND}\``
        );
        return 1;
    }

    return 0;
};

// Only the CLI entry exits. `vite-node <file>` can drop the file from argv, so
// also honour the yarn lifecycle line and the runner stack; Vitest always wins.
const modulePath = fileURLToPath(import.meta.url);
const entryPattern = /(?:^|[/\\])sync-vault\.[cm]?[jt]sx?$/;
const entryStack = new Error().stack ?? '';
const isEntry =
    !process.env.VITEST &&
    (process.argv.slice(1).some((token) => entryPattern.test(token.split('?')[0].split('#')[0])) ||
        String(process.env.npm_lifecycle_script ?? '').split(/\s+/).some((token) => entryPattern.test(token)) ||
        (entryStack.includes('ViteNodeRunner') && entryStack.includes(modulePath)));

if (isEntry) {
    process.exitCode = syncVault();
}
