package index

import (
	"bytes"
	"encoding/json"
	"regexp"
)

var archiveFile = regexp.MustCompile(`^(pages|directories)/([a-f0-9]{64})\.bin$`)

type objectManifest struct {
	Format  string           `json:"format"`
	Version int              `json:"version"`
	Task    json.RawMessage  `json:"task"`
	Clock   string           `json:"clock"`
	Covered archiveVector    `json:"covered"`
	Frames  closureDirectory `json:"frames"`
	Files   closureDirectory `json:"files"`
	Payload string           `json:"payload"`
}

// The file directory commits to every object the client may read when restoring.
// The payload is opaque. Only the transport's frame proofs have a known layout.
func (c *closureReader) objectClosure(raw []byte, task json.RawMessage, candidate archiveVector, checks ...func(string) error) (map[string]bool, error) {
	var doc objectManifest
	if !closureCanonical(raw, &doc) || doc.Format != "tau-replica-archive" || doc.Version != 2 ||
		!bytes.Equal(task, doc.Task) || !doc.Covered.valid() || !doc.Covered.covers(candidate) ||
		doc.Files.Count < 1 || doc.Frames.Count < 1 || !archiveDigest.MatchString(doc.Payload) || len(checks) > 1 {
		return nil, ErrArchiveInvalid
	}
	if _, err := archiveCounter(doc.Clock, false); err != nil {
		return nil, err
	}
	list := closureReader{prefix: c.prefix, get: c.get, live: map[string]bool{}}
	var previous string
	if err := list.directory("files", doc.Files, 0, func(name string) error {
		match := archiveFile.FindStringSubmatch(name)
		if match == nil || name <= previous {
			return ErrArchiveInvalid
		}
		previous = name
		limit := 128 << 20
		if match[1] == "directories" {
			limit = closureDirectoryLimit
		}
		_, err := c.object(match[1], match[2], limit)
		return err
	}); err != nil {
		return nil, err
	}
	if !c.live[c.prefix+"pages/"+doc.Payload+".bin"] {
		return nil, ErrArchiveInvalid
	}
	frames := closureReader{prefix: c.prefix, get: func(name string) ([]byte, error) {
		if !c.live[name] {
			return nil, ErrArchiveInvalid
		}
		return c.get(name)
	}}
	var check func(string) error
	if len(checks) == 1 {
		check = checks[0]
	}
	if err := frames.directory("frames", doc.Frames, 0, check); err != nil {
		return nil, err
	}
	for name := range list.live {
		if c.live[name] {
			return nil, ErrArchiveInvalid
		}
		c.live[name] = true
	}
	return c.live, nil
}
