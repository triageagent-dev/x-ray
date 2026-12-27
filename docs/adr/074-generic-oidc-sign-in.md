# ADR-074: Generic OpenID Connect Sign-In, Restricted to a Group

**Status:** Implemented

## Context

Sign-in offers GitHub (ADR-022), Microsoft Entra and Google (ADR-063). A team that
already runs Authentik, Keycloak, Dex or another OpenID Connect issuer has none of
those for everyone: people must create accounts at a vendor just to reach the UI,
voice and MCP.

## Decision

OIDC is a fourth provider, built like Google: `--oidc-issuer`, `--oidc-client-id`,
`--oidc-client-secret` and `--oidc-group` (or `OIDC_*`, chart `oidc.secretName`),
routes `/v1/auth/oidc` and `/v1/auth/oidc/callback`, and `oidc:<sub>` as the user
ID, since `sub` is stable and the username and email can change.

- **Endpoints come from discovery** at `{issuer}/.well-known/openid-configuration`.
  The discovery document's `issuer` must match `--oidc-issuer`.
- **The ID token signature is verified against the issuer JWKS.** Unlike Google
  (ADR-063), a generic issuer is not a single trusted token endpoint we hard-code.
  RS256/384/512 and ES256/384/512 are accepted. `iss`, `aud`, `exp` and `sub` are
  checked; every check fails closed.
- **The group is checked on the ID token.** `--oidc-groups-claim` names the claim
  (default `groups`). The claim must be a string array or a single string; anything
  else is a refusal. The authorize request asks for `openid profile email groups`.
- Display name: `preferred_username`, else `email`, else `name`, else `sub`.
- The startup rules of ADR-027 apply: an OIDC client without `--oidc-group` refuses
  to start unless `--allow-any-user`, and `--dev` cannot be combined with it.
  `--oidc-issuer` and `--oidc-client-secret` are required with the client id.
- `--access-users` and `--access-admins` take `oidc:<sub>` (ADR-066). The IdP group
  is the first gate; the lists, when set, are the second.
- The OIDC client secret joins the inputs of the session key and the MCP signing
  seed (ADR-047, ADR-050). Empty inputs are skipped, so a deployment without OIDC
  derives the same keys as before and nobody is logged out.
- MCP stays on its own credentials. With `--mcp-oauth`, `/authorize` still requires
  the web session, so an OIDC login is enough to mint an MCP JWT.

## Consequences

- A team on Authentik or any other OIDC issuer signs in with the accounts it
  already has.
- Discovery, the token exchange and JWKS fetches have a 10 s timeout, and each
  response is read up to 1 MiB. JWKS keys are cached for an hour.
- `NewServer` takes `WithOIDCOAuth`, so its existing callers are unchanged.
- Cluster rollout (dropping `--dev`, pointing the chart at an issuer) is a
  separate change.

## Alternatives

- A vendor-specific Authentik client: fewer moving parts for one IdP, and every
  other issuer would need its own.
- Trusting the token endpoint over TLS without verifying the ID token signature,
  as Google does: a generic issuer is not a URL we hard-code.
- Putting groups inside `--access-users`: that is ADR-066 phase 2, not this
  provider.
