package config

import (
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"slices"
	"strings"

	"github.com/taunote/tau-sync-server/internal/auth"
)

// An archive owns a dedicated namespace. It cannot be inferred from existing objects.
type ArchiveScope struct {
	Source         string `json:"source"`
	Epoch          string `json:"epoch"`
	ProtocolEpoch  int    `json:"protocolEpoch"`
	SchemaRevision int    `json:"schemaRevision"`
	Profile        string `json:"profile"`
	Checkpoint     string `json:"checkpoint"`
}
type ArchiveDataScope struct {
	SchemaRevision int    `json:"schemaRevision"`
	Profile        string `json:"profile"`
}
type Archive struct {
	AdditionalProfiles []ArchiveDataScope `json:"additionalProfiles,omitempty"`
	DataScope          *ArchiveDataScope  `json:"dataScope,omitempty"`
	SchemaHistory      string             `json:"schemaHistory,omitempty"`
	ImportExisting     bool               `json:"importExisting,omitempty"`
	Scope              ArchiveScope       `json:"scope"`
	Members            []string           `json:"members"`
	Tokens             map[string]string  `json:"tokens"`
	InviteTokens       []string           `json:"inviteTokens,omitempty"`
	Since              *int64             `json:"since,omitempty"`
	AllowCollection    *bool              `json:"allowCollection,omitempty"`
}

var actorPattern = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,256}$`)
var hashPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

func ValidActor(actor string) bool { return actorPattern.MatchString(actor) }
func (a Archive) Valid() bool {
	s := a.Scope
	if s.Source == "" || s.Epoch == "" || s.Checkpoint == "" || !hashPattern.MatchString(s.Profile) ||
		s.ProtocolEpoch != 1 || s.SchemaRevision < 1 || len(a.Members) == 0 ||
		(a.Since != nil && (*a.Since < 0 || *a.Since > 9007199254740991)) {
		return false
	}
	if a.SchemaHistory != "" && !hashPattern.MatchString(a.SchemaHistory) {
		return false
	}
	if origin := a.DataScope; origin != nil {
		if origin.SchemaRevision < 1 || origin.SchemaRevision > s.SchemaRevision || !hashPattern.MatchString(origin.Profile) {
			return false
		}
		if origin.Profile != s.Profile && (origin.SchemaRevision == s.SchemaRevision || a.SchemaHistory == "") {
			return false
		}
	}
	for _, extra := range a.AdditionalProfiles {
		if a.DataScope == nil || a.SchemaHistory == "" || extra.SchemaRevision <= a.DataScope.SchemaRevision || extra.SchemaRevision >= s.SchemaRevision || !hashPattern.MatchString(extra.Profile) {
			return false
		}
	}
	seen := map[string]bool{}
	for _, actor := range a.Members {
		if !ValidActor(actor) || seen[actor] {
			return false
		}
		seen[actor] = true
	}
	for actor := range a.Tokens {
		if !ValidActor(actor) {
			return false
		}
	}
	return len(a.Tokens) > 0
}

func (c *Config) parseArchives(raw string) error {
	if raw == "" {
		return nil
	}
	invalid := errors.New("invalid_archive_configuration")
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&c.Archives) != nil || dec.Decode(new(any)) != io.EOF || c.Archives == nil {
		return invalid
	}
	used := map[string]bool{}
	for ns, a := range c.Archives {
		if !auth.ValidNamespace(ns) || !a.Valid() {
			return invalid
		}
		tokens := slices.Clone(a.InviteTokens)
		for _, token := range a.Tokens {
			tokens = append(tokens, token)
		}
		for _, token := range tokens {
			if used[token] || !slices.Equal(c.Tokens[token], []string{ns}) {
				return invalid
			}
			used[token] = true
		}
	}
	return nil
}
