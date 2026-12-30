package xray

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"
)

// AccessGrants names, by principal, who may sign in and who gets the admin
// interface (an MCP token, voice writes), for every sign-in provider. They come
// from the deployment's configuration (--access-users, --access-admins), never
// from code. ADR-066.
//
// A principal belongs to one provider and never matches a session of another:
// an Entra UPN can look like a Google address.
type AccessGrants struct {
	users  []string // normalised principals; empty with no admins = whoever the provider admits
	admins []string // normalised principals; may sign in and get the admin interface
}

// grants is process-wide, like the session store; main sets it once at startup.
var grants AccessGrants

// SetAccessGrants installs the grants. Call before serving.
func SetAccessGrants(g AccessGrants) { grants = g }

const principalForms = "google:<address>, google:*@<domain>, github:<numeric user id>, azure:<object id>, oidc:<sub>"

var azureOID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// NewAccessGrants parses comma-separated principal lists. A google address must
// be in the Workspace domain (--google-domain): sign-in then admits only that
// domain's managed accounts (the hd claim), whereas a consumer Google account can
// carry a verified address on any domain and would match a list without that
// check. GitHub, Entra and OIDC principals are the numeric id, the object id
// and the subject, the same ids the session carries: a login, UPN or username
// can be renamed and re-registered. An OIDC subject is kept as written.
func NewAccessGrants(users, admins, domain string) (AccessGrants, error) {
	domain = strings.ToLower(strings.TrimSpace(domain))
	u, err := parsePrincipals(users, domain, true)
	if err != nil {
		return AccessGrants{}, fmt.Errorf("access users: %w", err)
	}
	a, err := parsePrincipals(admins, domain, false)
	if err != nil {
		return AccessGrants{}, fmt.Errorf("access admins: %w", err)
	}
	return AccessGrants{users: u, admins: a}, nil
}

func parsePrincipals(list, domain string, wildcard bool) ([]string, error) {
	var out []string
	for _, e := range strings.Split(list, ",") {
		e = strings.TrimSpace(e)
		if e == "" {
			continue
		}
		p, err := parsePrincipal(e, domain, wildcard)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	if len(out) == 0 && strings.TrimSpace(list) != "" {
		// Blank entries only (",") would otherwise leave the lists empty, which
		// means "anyone the provider admits": fail closed instead.
		return nil, fmt.Errorf("%q holds no principal; use one of %s", list, principalForms)
	}
	return out, nil
}

func parsePrincipal(e, domain string, wildcard bool) (string, error) {
	if !isASCII(e) {
		return "", fmt.Errorf("%q is not ASCII; use one of %s", e, principalForms)
	}
	if strings.IndexFunc(e, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return "", fmt.Errorf("%q holds whitespace or a control character; use one of %s", e, principalForms)
	}
	provider, id, ok := strings.Cut(e, ":")
	if !ok {
		return "", fmt.Errorf("%q has no known provider prefix; use one of %s", e, principalForms)
	}
	provider = strings.ToLower(provider)
	switch provider {
	case "google":
		id = strings.ToLower(id)
		local, host, ok := strings.Cut(id, "@")
		if !ok || local == "" {
			return "", fmt.Errorf("%q is not an address; use one of %s", e, principalForms)
		}
		if domain == "" {
			return "", fmt.Errorf("google principals need --google-domain")
		}
		if host != domain {
			return "", fmt.Errorf("%q is outside the Workspace domain %s", e, domain)
		}
		if strings.Contains(local, "*") && local != "*" {
			return "", fmt.Errorf("%q: only google:*@%s may use *; use one of %s", e, domain, principalForms)
		}
		if local == "*" && !wildcard {
			// One entry in the wrong list would make the whole domain admin: admins are named one by one.
			return "", fmt.Errorf("%q: a domain entry admits members to sign in; name each admin", e)
		}
	case "github":
		id = strings.ToLower(id)
		if id == "" || strings.Trim(id, "0123456789") != "" {
			return "", fmt.Errorf("%q is not a numeric GitHub user id; use one of %s", e, principalForms)
		}
	case "azure":
		id = strings.ToLower(id)
		if !azureOID.MatchString(id) {
			return "", fmt.Errorf("%q is not an Entra object id (a GUID); use one of %s", e, principalForms)
		}
	case "oidc":
		if id == "" {
			return "", fmt.Errorf("%q is not an OIDC subject; use one of %s", e, principalForms)
		}
		// The subject is case-sensitive: keep it as written.
	default:
		return "", fmt.Errorf("%q has no known provider prefix; use one of %s", e, principalForms)
	}
	return provider + ":" + id, nil
}

// RequireProviders fails when a principal names a provider that is not
// configured, so a grant can never sit unused behind a missing sign-in.
func (g AccessGrants) RequireProviders(google, github, azure, oidc bool) error {
	configured := map[string]bool{"google": google, "github": github, "azure": azure, "oidc": oidc}
	for _, p := range slices.Concat(g.users, g.admins) {
		provider, _, _ := strings.Cut(p, ":")
		if !configured[provider] {
			return fmt.Errorf("access principal %q needs %s sign-in; set --%s-client-id", p, provider, provider)
		}
	}
	return nil
}

// Counts reports the list sizes, for the start-up log.
func (g AccessGrants) Counts() (users, admins int) { return len(g.users), len(g.admins) }

// principalOf is the normalised principal a session is matched as: the full
// address for Google (the session id is the account's sub), the session id for
// GitHub and Entra, and the session id unchanged for OIDC, whose subject is
// case-sensitive. A non-ASCII Google address yields "", which no list holds, so
// it matches nothing (isASCII).
func principalOf(userID, username string) string {
	if isGoogleSession(userID) {
		if !isASCII(username) {
			return ""
		}
		return "google:" + strings.ToLower(username)
	}
	if strings.HasPrefix(userID, "oidc:") {
		return userID
	}
	return strings.ToLower(userID)
}

func isGoogleSession(userID string) bool { return strings.HasPrefix(userID, "google:") }

// allowsUser reports whether a session may use the server at all, for every
// provider. With no lists the provider's own gate decides.
func (g AccessGrants) allowsUser(userID, username string) bool {
	if len(g.users) == 0 && len(g.admins) == 0 {
		return true
	}
	p := principalOf(userID, username)
	return listHas(g.users, p) || slices.Contains(g.admins, p)
}

// listHas reports whether a list names the principal: exactly, or for a Google
// address through google:*@<domain>, which names every account of the domain.
func listHas(list []string, p string) bool {
	local, host, ok := strings.Cut(strings.TrimPrefix(p, "google:"), "@")
	if strings.HasPrefix(p, "google:") && ok && local == "*" {
		return false // a session named like the entry is not a real address
	}
	return slices.Contains(list, p) || strings.HasPrefix(p, "google:") && ok && local != "" && slices.Contains(list, "google:*@"+host)
}

// isAdmin reports whether a session gets the admin interface by principal.
func (g AccessGrants) isAdmin(userID, username string) bool {
	return slices.Contains(g.admins, principalOf(userID, username)) // exact: a domain entry never makes an admin
}

// voiceWriters is the voice write allowlist for one session: the configuration
// cell's hashes, plus this user's hash when a grant makes them an admin.
func voiceWriters(writeAllowed []string, userID, username, userHash string) []string {
	if userHash == "" || !grants.isAdmin(userID, username) {
		return writeAllowed
	}
	return append(slices.Clone(writeAllowed), userHash)
}

// isASCII guards principal comparison: strings.ToLower folds some non-ASCII runes
// (the Kelvin sign) into ASCII letters, and Google issues ASCII addresses.
func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

// promptName is the name a model is told: a Google session is named by its full
// address for the grants, and an OIDC one by its address when the issuer sends no
// username, but only the local part goes into a prompt.
func promptName(userID, username string) string {
	if isGoogleSession(userID) || strings.HasPrefix(userID, "oidc:") {
		local, _, _ := strings.Cut(username, "@")
		return local
	}
	return username
}
