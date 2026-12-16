# Git hooks

Versioned hooks for this repository. Enable them once per clone:

```sh
git config core.hooksPath .githooks
```

- `pre-commit` runs `gitleaks protect --staged` on the staged changes only. It is skipped with a hint if `gitleaks` is not installed.
- `commit-msg` rejects `Co-Authored-By:` trailers (and "Generated with …" footers) naming an AI tool such as Claude, Anthropic, Gemini, Antigravity, OpenAI, ChatGPT or Copilot.
