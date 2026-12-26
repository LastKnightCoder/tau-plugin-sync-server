package index

import (
	"bytes"
	"compress/zlib"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	closureDirectoryLimit = 256 << 10
	closureChunk          = 1 << 20
	closureFieldLimit     = 256 << 20
	closureMaxInteger     = 1<<53 - 1
)

type closureDirectory struct {
	Count  int64  `json:"count"`
	Hash   string `json:"hash"`
	Height int    `json:"height"`
}
type closureManifest struct {
	Basis  string `json:"basis"`
	Clock  string `json:"clock"`
	Format string `json:"format"`
	Header struct {
		Baseline       int64           `json:"baselineRowCount"`
		Clock          string          `json:"clock"`
		Covered        archiveVector   `json:"covered"`
		Current        json.RawMessage `json:"current"`
		Count          int64           `json:"currentRowCount"`
		Epoch          string          `json:"epoch"`
		Format         string          `json:"format"`
		Original       json.RawMessage `json:"original"`
		Profiles       []string        `json:"profiles"`
		ProtocolEpoch  int             `json:"protocolEpoch"`
		SchemaRevision int             `json:"schemaRevision"`
		Source         string          `json:"source"`
		Version        int             `json:"version"`
	} `json:"header"`
	Pages struct {
		Fields   closureDirectory            `json:"fields"`
		Frames   closureDirectory            `json:"frames"`
		Sections map[string]closureDirectory `json:"sections"`
	} `json:"pages"`
	Task    json.RawMessage `json:"task"`
	Version int             `json:"version"`
}

func closureCanonical(raw []byte, target any) bool {
	if !utf8.Valid(raw) || json.Unmarshal(raw, target) != nil {
		return false
	}
	canonical, err := archiveCanonical(target)
	return err == nil && bytes.Equal(canonical, raw)
}

func (m *closureManifest) valid(task json.RawMessage) bool {
	var scope archiveTask
	if !bytes.Equal(task, m.Task) || json.Unmarshal(task, &scope) != nil || m.Format != "tau-replica-archive" ||
		m.Version != 1 || !archiveDigest.MatchString(m.Basis) || scope.ProtocolEpoch != 1 {
		return false
	}
	h := m.Header
	checkpoint, err := archiveCanonical(map[string]any{
		"protocol": 1, "epoch": scope.Epoch, "id": scope.Checkpoint, "profile": scope.Profile, "source": scope.Source, "rows": []any{},
	})
	if err != nil || !bytes.Equal(checkpoint, h.Current) || !bytes.Equal(h.Current, h.Original) ||
		h.Source != scope.Source || h.Epoch != scope.Epoch || h.SchemaRevision != scope.SchemaRevision ||
		h.ProtocolEpoch != scope.ProtocolEpoch || h.Version != 1 || h.Format != "tau-replica-rollup" ||
		h.Count < 0 || h.Count > closureMaxInteger || h.Baseline < 0 || h.Baseline > h.Count ||
		!h.Covered.valid() || !h.Covered.covers(scope.Candidate) || !scope.Candidate.covers(scope.Covered) ||
		len(h.Profiles) == 0 || len(h.Profiles) > 1024 || h.Profiles[len(h.Profiles)-1] != scope.Profile {
		return false
	}
	profiles := map[string]bool{}
	for _, hash := range h.Profiles {
		if !archiveDigest.MatchString(hash) || profiles[hash] {
			return false
		}
		profiles[hash] = true
	}
	cut, errCut := archiveCounter(m.Clock, true)
	clock, errClock := archiveCounter(h.Clock, true)
	return errCut == nil && errClock == nil && cut <= clock && m.Pages.Frames.Count > 0 &&
		len(m.Pages.Sections) == 6 && m.Pages.Sections["anchor"].Count == 1 &&
		m.Pages.Sections["profiles"].Count > 0 && m.Pages.Sections["frames"].Count == 0
}

// 只标记按本次目录、内容摘要和大小重新核对过的对象。
type closureReader struct {
	prefix string
	get    func(string) ([]byte, error)
	live   map[string]bool
	fields map[string]int
}

func (c *closureReader) object(kind, hash string, maxBytes int) ([]byte, error) {
	if !archiveDigest.MatchString(hash) {
		return nil, ErrArchiveInvalid
	}
	name := c.prefix + kind + "/" + hash + ".bin"
	data, err := c.get(name)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 || len(data) > maxBytes || archiveHash(data) != hash {
		return nil, ErrArchiveInvalid
	}
	if c.live != nil {
		c.live[name] = true
	}
	return data, nil
}

func (c *closureReader) directory(kind string, node closureDirectory, offset int64, visit func(string) error) error {
	if node.Count < 0 || node.Count > closureMaxInteger || node.Height < 0 || node.Height > 8 || (node.Count == 0 && node.Height != 0) {
		return ErrArchiveInvalid
	}
	data, err := c.object("directories", node.Hash, closureDirectoryLimit)
	if err != nil {
		return err
	}
	var page struct {
		Height int               `json:"height"`
		Items  []json.RawMessage `json:"items"`
		Kind   string            `json:"kind"`
		Offset int64             `json:"offset"`
	}
	if !closureCanonical(data, &page) || page.Items == nil || len(page.Items) > 2048 ||
		page.Height != node.Height || page.Kind != kind || page.Offset != offset {
		return ErrArchiveInvalid
	}
	var count int64
	for _, raw := range page.Items {
		if node.Height == 0 {
			var item string
			if json.Unmarshal(raw, &item) != nil || len(item) == 0 || len(item) > 4096 ||
				(kind != "parts" && kind != "files" && !archiveDigest.MatchString(item)) || count >= node.Count {
				return ErrArchiveInvalid
			}
			if visit != nil {
				if err := visit(item); err != nil {
					return err
				}
			}
			count++
		} else {
			var child closureDirectory
			if !closureCanonical(raw, &child) || child.Height != node.Height-1 || child.Count < 1 ||
				child.Count > node.Count-count {
				return ErrArchiveInvalid
			}
			if err := c.directory(kind, child, offset+count, visit); err != nil {
				return err
			}
			count += child.Count
		}
	}
	if count != node.Count {
		return ErrArchiveInvalid
	}
	return nil
}

func verifyArchiveClosure(root string, task json.RawMessage, digest string, get func(string) ([]byte, error), frameCheck ...func(string) error) (map[string]bool, error) {
	c := closureReader{root + "archive-v1/", get, map[string]bool{}, map[string]int{}}
	raw, err := c.object("roots", digest, closureDirectoryLimit)
	if err != nil {
		return nil, err
	}
	var t archiveTask
	if json.Unmarshal(task, &t) != nil {
		return nil, ErrArchiveInvalid
	}
	if t.Objects {
		return c.objectClosure(raw, task, t.Candidate, frameCheck...)
	}
	var manifest closureManifest
	if !closureCanonical(raw, &manifest) || !manifest.valid(task) {
		return nil, ErrArchiveInvalid
	}
	if err := c.directory("fields", manifest.Pages.Fields, 0, func(hash string) error { return c.field(hash, true) }); err != nil {
		return nil, err
	}
	var check func(string) error
	if len(frameCheck) > 1 {
		return nil, ErrArchiveInvalid
	}
	if len(frameCheck) == 1 {
		check = frameCheck[0]
	}
	if err := c.directory("frames", manifest.Pages.Frames, 0, check); err != nil {
		return nil, err
	}
	rows := closureRows{manifest: &manifest, addresses: map[[32]byte]bool{}}
	for _, section := range []string{"anchor", "profiles", "current", "origins", "metadata", "frames"} {
		err := c.directory("parts", manifest.Pages.Sections[section], 0, func(descriptor string) error {
			return c.part(section, descriptor, &rows)
		})
		if err != nil {
			return nil, err
		}
	}
	h := manifest.Header
	if !rows.anchor || rows.profiles != len(h.Profiles) || rows.current != h.Count || rows.current-rows.created != h.Baseline {
		return nil, ErrArchiveInvalid
	}
	return c.live, nil
}

type closureBytes []byte

func (b *closureBytes) uint() int {
	n, width := binary.Uvarint(*b)
	if width <= 0 || n > closureMaxInteger || n > math.MaxInt {
		return -1
	}
	*b = (*b)[width:]
	return int(n)
}
func (b *closureBytes) take(n int) []byte {
	if n < 0 || n > len(*b) {
		return nil
	}
	out := (*b)[:n]
	*b = (*b)[n:]
	return out
}

func closureInflate(data []byte, rawBytes int) ([]byte, error) {
	header := "TR\x01\x00" + strconv.Itoa(rawBytes) + "|"
	if !bytes.HasPrefix(data, []byte(header)) {
		return nil, ErrArchiveInvalid
	}
	payload := closureBytes(data[len(header):])
	if payload.uint() != rawBytes || len(payload) < 6 || payload[1]&32 != 0 {
		return nil, ErrArchiveInvalid
	}
	compressed := bytes.NewReader(payload)
	stream, err := zlib.NewReader(compressed)
	if err != nil {
		return nil, ErrArchiveInvalid
	}
	raw, err := io.ReadAll(io.LimitReader(stream, int64(rawBytes)+1))
	if stream.Close() != nil || err != nil || compressed.Len() != 0 || len(raw) != rawBytes {
		return nil, ErrArchiveInvalid
	}
	return raw, nil
}

// 逐页读取 TR 压缩容器，输入、展开长度、记录数和尾部均须匹配。
func (c *closureReader) part(section, descriptor string, rows *closureRows) error {
	var part struct {
		Bytes    int    `json:"bytes"`
		Hash     string `json:"hash"`
		Items    int    `json:"items"`
		Kind     string `json:"kind"`
		RawBytes int    `json:"rawBytes"`
	}
	if !closureCanonical([]byte(descriptor), &part) || part.Kind != section ||
		part.Bytes < 1 || part.Bytes > 128<<20 || part.RawBytes < 1 || part.RawBytes > 65<<20 ||
		part.Items < 1 || part.Items > 1000 {
		return ErrArchiveInvalid
	}
	data, err := c.object("pages", part.Hash, part.Bytes)
	if err != nil {
		return err
	}
	if len(data) != part.Bytes {
		return ErrArchiveInvalid
	}
	raw, err := closureInflate(data, part.RawBytes)
	if err != nil {
		return err
	}
	page := closureBytes(raw)
	if page.uint() != part.Items {
		return ErrArchiveInvalid
	}
	for range part.Items {
		item := page.take(page.uint())
		if len(item) == 0 {
			return ErrArchiveInvalid
		}
		if err := rows.check(section, item, c); err != nil {
			return err
		}
	}
	if len(page) != 0 {
		return ErrArchiveInvalid
	}
	return nil
}

type closureRows struct {
	manifest               *closureManifest
	addresses              map[[32]byte]bool
	anchor                 bool
	profiles, profileBytes int
	current, created       int64
}

func closureAddress(row []byte) ([32]byte, error) {
	var input struct {
		Ref struct{ Table, Key, Birth string }
	}
	if !utf8.Valid(row) || json.Unmarshal(row, &input) != nil {
		return [32]byte{}, ErrArchiveInvalid
	}
	parts := []string{input.Ref.Table, input.Ref.Key, input.Ref.Birth}
	for _, text := range parts {
		if text == "" || utf8.RuneCountInString(text) > 4096 || strings.ContainsRune(text, 0) {
			return [32]byte{}, ErrArchiveInvalid
		}
	}
	// 标识符不含 NUL，使用定长摘要避免把整行或长主键保留到下一页。
	return sha256.Sum256([]byte(strings.Join(parts, "\x00"))), nil
}

func (rows *closureRows) check(section string, item []byte, c *closureReader) error {
	h := rows.manifest.Header
	switch section {
	case "anchor":
		if rows.anchor || !bytes.Equal(item, h.Original) {
			return ErrArchiveInvalid
		}
		rows.anchor = true
	case "profiles":
		rows.profileBytes += len(item)
		if rows.profiles >= len(h.Profiles) || rows.profileBytes > 64<<20 || !closureProfile(item, h.Profiles[rows.profiles]) {
			return ErrArchiveInvalid
		}
		rows.profiles++
	case "current":
		id, err := closureAddress(item)
		if err != nil || rows.addresses[id] || rows.current >= h.Count {
			return ErrArchiveInvalid
		}
		rows.addresses[id] = true
		rows.current++
		return c.references(item, true, true)
	case "origins":
		id, err := closureAddress(item)
		var origin map[string]json.RawMessage
		if err != nil || !rows.addresses[id] || json.Unmarshal(item, &origin) != nil || len(origin) != 2 || origin["ref"] == nil {
			return ErrArchiveInvalid
		}
		delete(rows.addresses, id)
		baseline := origin["baseline"]
		if bytes.Equal(baseline, []byte("null")) {
			rows.created++
			return nil
		}
		old, err := closureAddress(baseline)
		if err != nil || old != id {
			return ErrArchiveInvalid
		}
		return c.references(baseline, true, true)
	case "metadata":
		return c.metadata(item)
	default:
		return ErrArchiveInvalid
	}
	return nil
}

// 服务核对客户端写入的指纹原件和复制规则。SQL 归一化与重放仍由配对客户端完成。
func closureProfile(item []byte, hash string) bool {
	var profile struct {
		Version     int
		SchemaNames []string
		Fingerprint json.RawMessage
		Tables      []json.RawMessage
	}
	if archiveDecode(item, &profile) != nil || profile.Version != 1 || profile.Tables == nil ||
		profile.SchemaNames == nil || archiveHash(profile.Fingerprint) != hash {
		return false
	}
	type rules struct {
		Name                       string
		Fields, Groups, PrimaryKey []json.RawMessage
	}
	var fingerprint struct {
		Version int
		Tables  []rules
	}
	if json.Unmarshal(profile.Fingerprint, &fingerprint) != nil || fingerprint.Version != 1 ||
		fingerprint.Tables == nil || len(fingerprint.Tables) != len(profile.Tables) {
		return false
	}
	equal := func(a, b json.RawMessage) bool { return bytes.Equal(a, b) }
	for i, raw := range profile.Tables {
		var table struct {
			rules
			Columns []json.RawMessage
		}
		expected := fingerprint.Tables[i]
		if json.Unmarshal(raw, &table) != nil || table.Name == "" || table.Columns == nil ||
			table.Fields == nil || table.Groups == nil || table.PrimaryKey == nil ||
			table.Name != expected.Name ||
			!slices.EqualFunc(table.Fields, expected.Fields, equal) ||
			!slices.EqualFunc(table.Groups, expected.Groups, equal) ||
			!slices.EqualFunc(table.PrimaryKey, expected.PrimaryKey, equal) {
			return false
		}
	}
	return true
}

// archive-v1 的 metadata 为两层 encodeStoredKey。只在事件和收件箱原包中解释字段标记。
func (c *closureReader) metadata(item closureBytes) error {
	if !bytes.Equal(item.take(4), []byte{0xa1, 1, 2, 3}) {
		return ErrArchiveInvalid
	}
	table := string(item.take(item.uint()))
	index := -1
	switch table {
	case "replica_events":
		index = 4
	case "replica_inbox":
		index = 1
	case "replica_applications", "replica_publications", "replica_publication_members", "replica_publication_links", "replica_schema_versions":
	default:
		return ErrArchiveInvalid
	}
	if !bytes.Equal(item.take(1), []byte{4}) {
		return ErrArchiveInvalid
	}
	payload := closureBytes(item.take(item.uint()))
	if len(item) != 0 || !bytes.Equal(payload.take(2), []byte{0xa1, 1}) {
		return ErrArchiveInvalid
	}
	count := payload.uint()
	if count < 1 || count > len(payload) || count <= index {
		return ErrArchiveInvalid
	}
	for i := range count {
		tag := payload.take(1)
		if tag == nil || (i == index && tag[0] != 4) {
			return ErrArchiveInvalid
		}
		switch tag[0] {
		case 0:
		case 1:
			width := payload.take(1)
			if width == nil {
				return ErrArchiveInvalid
			}
			switch width[0] {
			case 0:
				n, size := binary.Uvarint(payload)
				if size < 1 || n > 2*closureMaxInteger+1 {
					return ErrArchiveInvalid
				}
				payload = payload[size:]
			case 1:
				if payload.take(8) == nil {
					return ErrArchiveInvalid
				}
			default:
				return ErrArchiveInvalid
			}
		case 2:
			raw := payload.take(8)
			if raw == nil {
				return ErrArchiveInvalid
			}
			value := math.Float64frombits(binary.BigEndian.Uint64(raw))
			if math.IsNaN(value) || math.IsInf(value, 0) {
				return ErrArchiveInvalid
			}
		case 3, 4:
			value := payload.take(payload.uint())
			if value == nil || (tag[0] == 3 && !utf8.Valid(value)) {
				return ErrArchiveInvalid
			}
			if i == index {
				if err := c.references(value, false, true); err != nil {
					return err
				}
			}
		default:
			return ErrArchiveInvalid
		}
	}
	if len(payload) != 0 {
		return ErrArchiveInvalid
	}
	return nil
}

func verifyEventFields(root string, protocolEpoch int, event []byte, get func(string) ([]byte, error), live map[string]bool) error {
	if protocolEpoch < 1 || len(event) == 0 || len(event) > 16<<20 {
		return ErrArchiveInvalid
	}
	c := closureReader{root + "data/epoch-" + strconv.Itoa(protocolEpoch) + "/fields/", get, live, map[string]int{}}
	return c.references(event, false, false)
}

func (c *closureReader) references(raw []byte, row, archived bool) error {
	if !bytes.Contains(raw, []byte(`"$tauField"`)) {
		return nil
	}
	if !utf8.Valid(raw) {
		return ErrArchiveInvalid
	}
	var slots []json.RawMessage
	if row {
		var r struct {
			Fields map[string]struct{ Value json.RawMessage }
		}
		if json.Unmarshal(raw, &r) != nil {
			return ErrArchiveInvalid
		}
		for _, f := range r.Fields {
			slots = append(slots, f.Value)
		}
	} else {
		type packet struct {
			Mutations []struct{ Fields map[string]json.RawMessage }
		}
		var frame struct {
			packet
			Kind  string
			Event packet
		}
		if json.Unmarshal(raw, &frame) != nil {
			return ErrArchiveInvalid
		}
		if frame.Kind == "publication" {
			frame.packet = frame.Event
		}
		for _, m := range frame.Mutations {
			for _, f := range m.Fields {
				slots = append(slots, f)
			}
		}
	}
	total := len(raw)
	for _, slot := range slots {
		if !bytes.Contains(slot, []byte(`"$tauField"`)) {
			continue
		}
		var value map[string]json.RawMessage
		if json.Unmarshal(slot, &value) != nil {
			return ErrArchiveInvalid
		}
		marker, found := value["$tauField"]
		if !found {
			continue
		}
		var hash string
		if len(value) != 1 || json.Unmarshal(marker, &hash) != nil || !archiveDigest.MatchString(hash) ||
			string(slot) != `{"$tauField":"`+hash+`"}` {
			return ErrArchiveInvalid
		}
		if !archived {
			if err := c.field(hash, false); err != nil {
				return err
			}
		}
		size, ok := c.fields[hash]
		if !ok {
			return ErrArchiveInvalid
		}
		total += size - len(slot)
		if total > closureFieldLimit {
			return ErrArchiveInvalid
		}
	}
	return nil
}

// 归档中的字段清单和分片均在 pages/ 下。普通事件仍使用分层的 fields/ 路径。
func (c *closureReader) field(hash string, archived bool) error {
	if _, ok := c.fields[hash]; ok {
		return nil
	}
	read := func(kind, digest string) ([]byte, error) {
		if archived {
			kind = "pages"
		}
		return c.object(kind, digest, closureChunk)
	}
	raw, err := read("roots", hash)
	if err != nil {
		return err
	}
	var manifest []json.RawMessage
	var length, whole string
	var pages [][]string
	if len(raw) > 1024 || !closureCanonical(raw, &manifest) || len(manifest) != 5 ||
		string(manifest[0]) != `"tau.field@1"` || string(manifest[1]) != `"canonical-field-json@1"` ||
		json.Unmarshal(manifest[2], &length) != nil || json.Unmarshal(manifest[3], &whole) != nil ||
		!archiveDigest.MatchString(whole) || json.Unmarshal(manifest[4], &pages) != nil ||
		len(pages) != 1 || len(pages[0]) != 2 {
		return ErrArchiveInvalid
	}
	size, err := strconv.Atoi(length)
	if err != nil || size <= closureChunk || size > closureFieldLimit || strconv.Itoa(size) != length {
		return ErrArchiveInvalid
	}
	count := (size + closureChunk - 1) / closureChunk
	if pages[0][0] != strconv.Itoa(count) {
		return ErrArchiveInvalid
	}
	page, err := read("pages", pages[0][1])
	if err != nil {
		return err
	}
	var list []json.RawMessage
	var chunks [][]string
	if len(page) > 1024+count*128 || !closureCanonical(page, &list) || len(list) != 2 || string(list[0]) != `"tau.field-parts@1"` ||
		json.Unmarshal(list[1], &chunks) != nil || len(chunks) != count {
		return ErrArchiveInvalid
	}
	digest := sha256.New()
	for i, chunk := range chunks {
		expected := min(closureChunk, size-i*closureChunk)
		if len(chunk) != 2 || chunk[0] != strconv.Itoa(expected) {
			return ErrArchiveInvalid
		}
		data, err := read("chunks", chunk[1])
		if err != nil {
			return err
		}
		if len(data) != expected {
			return ErrArchiveInvalid
		}
		digest.Write(data)
	}
	if hex.EncodeToString(digest.Sum(nil)) != whole {
		return ErrArchiveInvalid
	}
	c.fields[hash] = size
	return nil
}
