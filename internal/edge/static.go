package edge

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
)

// Static serves every alias from one backend. Phase 2 moves the aliases into
// the database; Phase 4 adds pools and weighted routing.
type Static struct {
	chatURL, name, apiKey string
	models                map[string]string // alias → backend model
	aliases               []string
}

// NewStatic parses the backend's base URL (the gateway appends
// /v1/chat/completions) and "alias=backend_model" pairs. It reports every
// problem at once.
func NewStatic(baseURL, apiKey string, pairs []string) (*Static, error) {
	var errs []error
	s := &Static{apiKey: apiKey, models: map[string]string{}}

	u, err := url.Parse(baseURL)
	switch {
	case baseURL == "":
		errs = append(errs, errors.New("backend URL is required"))
	case err != nil:
		errs = append(errs, fmt.Errorf("backend URL: %w", err))
	case u.Scheme != "http" && u.Scheme != "https", u.Host == "":
		errs = append(errs, fmt.Errorf("backend URL %q: want http:// or https:// with a host", baseURL))
	case u.RawQuery != "" || u.Fragment != "":
		errs = append(errs, fmt.Errorf("backend URL %q: must not have a query or fragment", baseURL))
	default:
		s.chatURL = u.JoinPath("v1", "chat", "completions").String()
		s.name = u.Host
	}

	if len(pairs) == 0 {
		errs = append(errs, errors.New("at least one model alias is required, as alias=backend_model"))
	}
	for _, p := range pairs {
		alias, model, ok := strings.Cut(p, "=")
		alias, model = strings.TrimSpace(alias), strings.TrimSpace(model)
		switch {
		case !ok || alias == "" || model == "":
			errs = append(errs, fmt.Errorf("model alias %q: want alias=backend_model", p))
		case s.models[alias] != "":
			errs = append(errs, fmt.Errorf("model alias %q is defined twice", alias))
		default:
			s.models[alias] = model
			s.aliases = append(s.aliases, alias)
		}
	}
	slices.Sort(s.aliases)
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return s, nil
}

// Resolve returns the backend for alias.
func (s *Static) Resolve(alias string) (Backend, bool) {
	model, ok := s.models[alias]
	if !ok {
		return Backend{}, false
	}
	return Backend{ChatURL: s.chatURL, Name: s.name, Model: model, APIKey: s.apiKey}, true
}

// Aliases returns every alias, sorted.
func (s *Static) Aliases() []string { return s.aliases }
