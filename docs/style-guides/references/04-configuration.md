# 4. Configuration

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

An operator learns a setting from its name and from the document next to its neighbours. A name or default that surprises them is a defect even when the code is right.

## 4.1 A boolean environment switch is named `_ENABLED`

A boolean environment variable MUST be named `..._ENABLED`, and a feature that is on by default MUST be turned off with `false`. A name MUST NOT end in `_DISABLED`. A rename covers the variable, the Go field, the helper and every admin or JSON key together, and the zero value MUST be checked at every struct literal.

Why: a negative switch makes the on-state a double negative, and the default inverts silently if one place keeps the old sense. A half rename leaves two names for one behaviour.

Bad:

```go
type settings struct {
	HostPingDisabled bool
}

func loadSettings() settings {
	return settings{HostPingDisabled: os.Getenv("GATEWAY_HOST_PING_DISABLED") == "true"}
}
```

Good:

```go
type settings struct {
	HostPingEnabled bool
}

func loadSettings() settings {
	return settings{HostPingEnabled: os.Getenv("GATEWAY_HOST_PING_ENABLED") != "false"}
}
```

Enforced by: the review skills; `git grep -E '[A-Z0-9_]+_DISABLED\b'` on the diff.

## 4.2 A released variable is renamed only through a compatibility path

An environment variable or setting that has shipped MUST NOT be renamed outright. The code MUST accept both names for at least one release, the new name wins when both are set, and the old name is logged as deprecated and documented as such. A name that was never released MAY be renamed directly.

Why: an operator who set the old name keeps running with it. A plain rename flips the behaviour for exactly those operators, for example switching a loop back on for every host that had turned it off.

Bad:

```go
func hostPingEnabled() bool {
	return os.Getenv("GATEWAY_HOST_PING_ENABLED") != "false"
}
```

Good:

```go
func hostPingEnabled() bool {
	if v, ok := os.LookupEnv("GATEWAY_HOST_PING_ENABLED"); ok {
		return v != "false"
	}
	if v, ok := os.LookupEnv("GATEWAY_HOST_PING_DISABLED"); ok {
		slog.Warn("GATEWAY_HOST_PING_DISABLED is deprecated, use GATEWAY_HOST_PING_ENABLED")
		return v != "true"
	}
	return true
}
```

Enforced by: review.

## 4.3 A default and a clamp are written once

Each setting MUST have one compiled default and one clamp, in one place, and every consumer MUST read the normalised value. A setting whose zero is meaningful MUST say so in its type, and a setting that cannot work below a lower bound MUST be clamped to it.

Why: a default written in three places drifts. The copies disagree after the next edit and one component runs with a value no other component believes.

Bad:

```go
func stallTimeout(cfg settings) time.Duration {
	if cfg.StallTimeout == 0 {
		return 30 * time.Second
	}
	return cfg.StallTimeout
}
```

Good:

```go
func normalize(cfg settings) settings {
	if cfg.StallTimeout == 0 {
		cfg.StallTimeout = defaultStallTimeout
	}
	cfg.SignEveryTokens = max(cfg.SignEveryTokens, minSignEveryTokens)
	return cfg
}
```

Enforced by: review.

## 4.4 A new setting is documented where its neighbours are

A pull request that adds an environment variable, setting, metric, log line or behaviour MUST document it in the same pull request, in the document where the settings next to it are described, with name, default, unit and effect. Every changed sentence MUST be true against the code at the tip of the pull request.

Why: an operator finds a setting by reading the table that holds its neighbours. A setting that exists only in code is invisible, and a number left stale in a doc contradicts the code it describes.

Bad:

```markdown
The gateway reads its settings from the environment.
```

Good:

```markdown
| `GATEWAY_STALL_TIMEOUT` | `30s` | Silence from a host stream after which the request is retried on another host. |
```

Enforced by: the review skills (a neighbouring setting is grepped in the docs); review.

## 4.5 A setting names the situation that needs it

A new setting MUST name in the pull request the operator situation that needs a value other than the default. Without one, the value MUST be a named constant.

Why: every setting is a surface to document, test and keep compatible. A knob nobody sets, or one set while its siblings are left alone, is cost with no user.

Bad:

```go
jitter := time.Duration(envInt("GATEWAY_RETRY_JITTER_PERCENT", 10)) * time.Second / 100
```

Good:

```go
const retryJitterPercent = 10
```

Enforced by: review.
