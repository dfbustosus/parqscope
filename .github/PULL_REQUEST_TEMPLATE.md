## Summary

<!-- Describe what this pull request changes and why. -->

## Type of Change

- [ ] Bug fix
- [ ] New feature / engine adapter / diagnostic rule
- [ ] Leaderboard benchmark submission
- [ ] Documentation / CI / packaging

## Verification Checklist

- [ ] `./scripts/check.sh` passes locally
- [ ] Added or updated unit / contract tests
- [ ] If Trace JSON schema changed, regenerated `docs/schema.json` (`cargo run -- --schema > docs/schema.json`)
- [ ] If Web Studio (`web/`) changed, rebuilt `src/ui/assets/` and `docs/site/studio/`
- [ ] No `unsafe` code introduced
