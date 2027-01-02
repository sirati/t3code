# FAQ

## What do I pay for?

T3 Code is free. Use your existing Claude Code subscription or another [provider account](./install.md#providers). T3 Connect includes [three host machines](./remote-access.md#more-machines-with-t3-chat). A phone or browser controls a host and doesn't count toward this limit.

## Can I add a bunch of accounts for one provider?

I don't think T3 Code is the right place to manage a pile of accounts. If we add an auto-switcher, we are risking TOS bans for our users.

A separate work account is fine. Setup for two: [Codex](./providers-codex.md#use-multiple-accounts) · [Claude](./providers-claude.md#multiple-accounts-and-presets). For a bigger pool, manage them outside T3 Code with a self-hosted proxy like [CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI). I walked through how I use 6 Claude subs and 3 Codex subs in [this video](https://www.youtube.com/watch?v=D8PikZ1KhUo), and wrote up the setup in [this guide](https://gist.github.com/t3dotgg/59a521d2ee8d70aaf90e280c175072af). Hand it to your agent and it will walk you through it. Early apologies if it gets you banned 💀 After you set up a hub, T3 Code can show its pooled limits under Usage. [Connect a hub](./usage.md#connect-a-cliproxyapi-hub)

## Can I use local models or an API key?

See [Claude routers](./providers-claude.md#openrouter-and-local-routers) and [text generation](./text-generation.md) for titles and summaries. Chat requires a configured agent.

## Where does my code go?

Your host runs the agent, which sends context to its provider. [T3 Connect](./remote-access.md) routes remote sessions through a Cloudflare tunnel when a direct route isn't available. Check [telemetry and mobile diagnostics](./telemetry.md) separately.

## Why is my provider missing?

Check the CLI and sign-in on the host. Set its [Command](./install.md#providers) if the server uses a different `PATH`. For connection failures check [environment diagnostics](./t3-connect-troubleshooting.md).

## Open source licenses

Open **Settings → About → Legal → Open source licenses → View licenses** or **Settings → About T3 Code → Open source licenses** on mobile. The [MIT license](https://github.com/pingdotgg/t3code/blob/main/LICENSE) covers source code. Public forks need [their own branding](https://github.com/pingdotgg/t3code/blob/main/TRADEMARK.md).

## Do agents get my project's nix or direnv dev shell?

Yes, on macOS and Linux when `direnv` or `nix` is on the server's `PATH`. When a project's main checkout has an allowed `.envrc` or a `flake.nix`, T3 Code captures the dev shell once per project (preferring `direnv export json` when `.envrc` is present and falling back to `nix develop --profile` with a Nix GC root) and shares that capture across all worktrees of the project, relocating project-root paths to each worktree when agent shells source it. New worktrees get the dev shell right away without running Nix again. Only the first time a project's dev shell is captured do commands wait for it, for up to five minutes; the session itself starts right away. Staleness checks run on demand when a session prepares a directory (not on a background polling timer), and if a refresh fails, agents keep the last working dev shell. Set `T3CODE_NIX_DEV_SHELL=0` on the server to turn this off.

## Do agent commands end up in my shell history?

No. Claude and Codex run their commands in shells that skip your `~/.bashrc`, and Codex's shells are interactive, so bash would save their commands to `~/.bash_history` on exit and cut the file to its default 500 lines. T3 Code starts both with an empty `HISTFILE`, which every shell they open inherits, so bash saves nothing. Running `codex` or `claude` yourself outside T3 Code does not get this.
