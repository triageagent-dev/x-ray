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
- **The issuer must use `https`.** The signing keys come from it, so whoever can
  change that traffic can sign in as anyone. The server refuses to start with an
  `http` issuer, and refuses discovery whose authorization, token or JWKS endpoint
  is `http`, or a redirect to one. `http` is accepted only on `localhost`, a name
  under `.localhost` (RFC 6761) or a loopback address, for local development.
- **The ID token signature is verified against the issuer JWKS.** Unlike Google
  (ADR-063), a generic issuer is not a single trusted token endpoint we hard-code.
  RS256/384/512 and ES256/384/512 are accepted. `iss`, `aud`, `exp`, `nonce` and
  `sub` are checked; every check fails closed. When `aud` has several values,
  `azp` must name this client. A present `azp` must name this client even with a
  single audience.
- **The login uses a nonce and PKCE.** The authorize request sends `nonce` and an
  S256 `code_challenge`. The token request sends the `code_verifier`. The nonce
  and verifier stay with the login state, including when another replica
  completes the callback.
- **The group is checked on the ID token.** `--oidc-groups-claim` names the claim
  (default `groups`). A dotted path such as `realm_access.roles` reads a nested
  claim; a top-level claim whose name contains a dot wins. The value must be a
  string array or a single string; anything else is a refusal. The authorize request
  asks for `openid profile email`. Extra
  scopes, including `groups`, come from `--oidc-scopes` (`OIDC_SCOPES`): some
  issuers reject an unknown scope with `invalid_scope`. The IdP must still put the
  group claim on the ID token.
- Display name: `preferred_username`, else `email`, else `name`, else `sub`.
- The startup rules of ADR-027 apply: an OIDC client without `--oidc-group` refuses
  to start unless `--allow-any-user`, and `--dev` cannot be combined with it.
  `--oidc-issuer` and `--oidc-client-secret` are required with the client id.
- `--access-users` and `--access-admins` take `oidc:<sub>` (ADR-066). The subject
  is compared exactly: an OIDC `sub` is case-sensitive. The IdP group is the first
  gate; the lists, when set, are the second.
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
