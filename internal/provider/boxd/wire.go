package boxd

import (
	"encoding/binary"
	"maps"
	"math"
	"math/bits"
	"slices"
	"unicode/utf8"
)

// The kinds of a value on the wire. The two others are groups, which no message here has.
const (
	kindNumber = 0
	kindEight  = 1
	kindBytes  = 2
	kindFour   = 5
)

const (
	maxDepth   = 8
	maxLabels  = 64
	maxLabel   = 1 << 10
	maxEgress  = 256
	maxRegions = 16
	maxRows    = 20_000
	maxID      = 128
	maxText    = 64 << 10
	maxNumber  = 1<<29 - 1 // of a field
)

// wireError names the rule that a message breaks. It never quotes the message.
type wireError string

// Error implements error.
func (e wireError) Error() string { return "the message " + string(e) }

func sizeNumber(v uint64) int64 { return int64(bits.Len64(v|1)+6) / 7 }

// sizeBytes is the length of a field below 16 that holds n bytes.
func sizeBytes(n int64) int64 { return 1 + sizeNumber(uint64(n)) + n }

func appendTag(b []byte, field, kind uint64) []byte { return binary.AppendUvarint(b, field<<3|kind) }

// appendNumber writes v also when it is zero, because a zero that is there differs from none.
func appendNumber(b []byte, field, v uint64) []byte {
	return binary.AppendUvarint(appendTag(b, field, kindNumber), v)
}

// appendMessage writes m also when it is empty.
func appendMessage(b []byte, field uint64, m []byte) []byte {
	return append(binary.AppendUvarint(appendTag(b, field, kindBytes), uint64(len(m))), m...)
}

// appendText leaves out an empty text, which means the same as none.
func appendText(b []byte, field uint64, s string) []byte {
	if s == "" {
		return b
	}
	return appendMessage(b, field, []byte(s))
}

// appendLabels sorts by key, so that one request always has the same bytes.
func appendLabels(b []byte, field uint64, labels map[string]string) []byte {
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		b = appendMessage(b, field, appendText(appendText(nil, 1, k), 2, labels[k]))
	}
	return b
}

// createRequest is everything about a machine that burst may choose. encode adds the fixed
// part, and nothing else can reach the wire.
type createRequest struct {
	name, org, size string
	labels          map[string]string
	egress          []string
	deleteAfter     uint64 // seconds
}

func (r createRequest) encode() []byte {
	config := appendMessage(nil, 4, appendNumber(nil, 1, 0)) // never suspend a quiet job
	config = appendMessage(config, 5, appendNumber(nil, 1, 0))
	config = appendNumber(config, 7, 0) // traffic of the job itself counts as work
	spec := appendNumber(nil, 1, 1)
	spec = appendText(spec, 3, r.size)
	spec = appendLabels(spec, 4, r.labels)
	spec = appendNumber(spec, 6, 1)
	for _, e := range r.egress {
		spec = appendText(spec, 7, e)
	}
	b := appendText(nil, 1, r.name)
	b = appendMessage(b, 8, config)
	b = appendText(b, 9, r.org)
	b = appendNumber(b, 10, 1) // a private machine is invisible to the key of a reaper
	b = appendMessage(b, 15, spec)
	b = appendNumber(b, 16, r.deleteAfter)
	return appendText(b, 18, "linux")
}

// encodeName is a request that holds one name in its first field: of an org or a machine.
func encodeName(id string) []byte { return appendText(nil, 1, id) }

func encodeVarsRequest(org, kind string) []byte { return appendText(encodeName(org), 2, kind) }

func encodeRowsRequest(org string) []byte { return appendNumber(encodeName(org), 4, 1) }

func encodeCommand(id, script string) []byte { return appendText(appendText(nil, 4, script), 5, id) }

func encodeReadRequest(id, path string) []byte { return appendText(encodeName(id), 2, path) }

// encodeWriteHead is the first message of an upload. It has no data.
func encodeWriteHead(id, path string, size int64) []byte {
	return appendNumber(appendNumber(encodeReadRequest(id, path), 3, 0o600), 4, uint64(size))
}

// field is one field as it comes from the wire.
type field struct {
	number uint64
	kind   uint64
	depth  int
	again  bool   // the message has had this field before
	value  uint64 // of a number
	data   []byte // of everything with a length
}

// parse hands each field of b to each. An encoder may order fields freely, but one that
// breaks any other rule can't be trusted about the rest.
func parse(b []byte, depth int, each func(f field) error) error {
	if depth > maxDepth {
		return wireError("is nested too deep")
	}
	var seen uint64
	for len(b) > 0 {
		tag, n := binary.Uvarint(b)
		f := field{number: tag >> 3, kind: tag & 7, depth: depth}
		if n <= 0 || f.number == 0 || f.number > maxNumber {
			return wireError("has a broken tag")
		}
		b = b[n:]
		length := uint64(0)
		switch f.kind {
		case kindNumber:
			if f.value, n = binary.Uvarint(b); n <= 0 {
				return wireError("has a broken number")
			}
			b = b[n:]
		case kindEight:
			length = 8
		case kindFour:
			length = 4
		case kindBytes:
			if length, n = binary.Uvarint(b); n <= 0 {
				return wireError("has a broken length")
			}
			b = b[n:]
		default:
			return wireError("has a field of an unknown kind")
		}
		if length > uint64(len(b)) {
			return wireError("ends early")
		}
		f.data, b = b[:length], b[length:]
		if f.number < 64 {
			f.again = seen&(1<<f.number) != 0
			seen |= 1 << f.number
		}
		if err := each(f); err != nil {
			return err
		}
	}
	return nil
}

func (f field) is(kind uint64) error {
	if f.kind != kind {
		return wireError("has a field of the wrong kind")
	}
	return nil
}

// once wants a field that a message has at most one time. A decoder that takes the last of
// two values would let a reply say two things.
func (f field) once(kind uint64) error {
	if f.again {
		return wireError("has one field twice")
	}
	return f.is(kind)
}

func (f field) unknown() error { return wireError("has a field that burst doesn't know") }

func decodeText(b []byte, _ int) (string, error) {
	if !utf8.Valid(b) {
		return "", wireError("has a text that is not UTF-8")
	}
	return string(b), nil
}

func (f field) text(into *string, most int) error {
	if err := f.once(kindBytes); err != nil {
		return err
	}
	if len(f.data) > most {
		return wireError("has a text that is too long")
	}
	s, err := decodeText(f.data, f.depth)
	*into = s
	return err
}

func (f field) id(into *string) error { return f.text(into, maxID) }

// bytes hands on a part of the message, which is only good until the next frame.
func (f field) bytes(into *[]byte) error {
	*into = f.data
	return f.once(kindBytes)
}

func (f field) uint64(into *uint64) error {
	*into = f.value
	return f.once(kindNumber)
}

func (f field) int64(into *int64) error {
	*into = int64(f.value)
	return f.once(kindNumber)
}

func (f field) uint32(into *uint32) error {
	if f.value > math.MaxUint32 {
		return wireError("has a number that is too large")
	}
	*into = uint32(f.value)
	return f.once(kindNumber)
}

func (f field) int32(into *int32) error {
	v := int64(f.value) // a negative one comes with its sign in all 64 bits
	if v < math.MinInt32 || v > math.MaxInt32 {
		return wireError("has a number that is too large")
	}
	*into = int32(v)
	return f.once(kindNumber)
}

func (f field) bool(into *bool) error {
	if f.value > 1 {
		return wireError("has a flag that is neither 0 nor 1")
	}
	*into = f.value == 1
	return f.once(kindNumber)
}

// there notes that the message has this field, and keeps nothing of it.
func (f field) there(into *bool) error {
	*into = true
	return f.once(kindBytes)
}

// tally counts the entries of a field, and keeps nothing of them.
func (f field) tally(into *int) error {
	*into++
	return f.is(kindBytes)
}

// tallyText is tally for texts.
func (f field) tallyText(into *int) error {
	if !utf8.Valid(f.data) {
		return wireError("has a text that is not UTF-8")
	}
	return f.tally(into)
}

func only[T any](f field, into **T, decode func(b []byte, depth int) (T, error)) error {
	if err := f.once(kindBytes); err != nil {
		return err
	}
	v, err := decode(f.data, f.depth+1)
	*into = &v
	return err
}

func more[T any](f field, into *[]T, most int, decode func(b []byte, depth int) (T, error)) error {
	if err := f.is(kindBytes); err != nil {
		return err
	}
	if len(*into) >= most {
		return wireError("has too many entries")
	}
	v, err := decode(f.data, f.depth+1)
	*into = append(*into, v)
	return err
}

// label adds one entry to a table of labels. A key that comes twice would hide a value.
func (f field) label(into *map[string]string) error {
	if err := f.is(kindBytes); err != nil {
		return err
	}
	var key, value string
	err := parse(f.data, f.depth+1, func(f field) error {
		switch f.number {
		case 1:
			return f.text(&key, maxLabel)
		case 2:
			return f.text(&value, maxLabel)
		}
		return f.unknown()
	})
	if err != nil {
		return err
	}
	if _, twice := (*into)[key]; twice {
		return wireError("has one label twice")
	}
	if len(*into) >= maxLabels {
		return wireError("has too many labels")
	}
	if *into == nil {
		*into = map[string]string{}
	}
	(*into)[key] = value
	return nil
}

type orgRow struct {
	id, name, slug string
	admin          bool
}

func decodeOrg(b []byte, depth int) (orgRow, error) {
	var o orgRow
	err := parse(b, depth, func(f field) error {
		switch f.number {
		case 1:
			return f.id(&o.id)
		case 2:
			return f.text(&o.name, maxText)
		case 3:
			return f.bool(&o.admin)
		case 4:
			return f.text(&o.slug, maxText)
		}
		return nil
	})
	return o, err
}

type orgsReply struct {
	orgs     []orgRow
	fallback string // the org that a call without one means
}

func decodeOrgs(b []byte) (orgsReply, error) {
	var r orgsReply
	err := parse(b, 1, func(f field) error {
		switch f.number {
		case 1:
			return more(f, &r.orgs, maxRows, decodeOrg)
		case 3:
			return f.id(&r.fallback)
		}
		return nil
	})
	return r, err
}

// decodeVars only counts, because an entry can hold the value of a variable.
func decodeVars(b []byte) (entries int, err error) {
	err = parse(b, 1, func(f field) error {
		if f.number == 1 {
			return f.tally(&entries)
		}
		return f.unknown() // a new way to list variables must not look like none
	})
	return entries, err
}

type regionRow struct {
	id, endpoint, state string
	home                bool
}

func decodeRegion(b []byte, depth int) (regionRow, error) {
	var r regionRow
	err := parse(b, depth, func(f field) error {
		switch f.number {
		case 1:
			return f.id(&r.id)
		case 4:
			return f.text(&r.endpoint, maxText)
		case 8:
			return f.bool(&r.home)
		case 9:
			return f.id(&r.state)
		}
		return nil
	})
	return r, err
}

type regionsReply struct {
	regions   []regionRow
	org, here string
}

func decodeRegions(b []byte) (regionsReply, error) {
	var r regionsReply
	err := parse(b, 1, func(f field) error {
		switch f.number {
		case 1:
			return more(f, &r.regions, maxRegions, decodeRegion)
		case 2:
			return f.id(&r.org)
		case 3:
			return f.id(&r.here)
		}
		return nil
	})
	return r, err
}

type machineSize struct {
	cpus   uint32
	memory uint64 // bytes
}

func decodeSize(b []byte, depth int) (machineSize, error) {
	var s machineSize
	err := parse(b, depth, func(f field) error {
		switch f.number {
		case 1:
			return f.uint32(&s.cpus)
		case 2:
			return f.uint64(&s.memory)
		}
		return nil
	})
	return s, err
}

type sizesReply struct {
	usual, ceiling machineSize
	granted        []machineSize // on top of the ceiling
}

func decodeSizes(b []byte) (sizesReply, error) {
	var r sizesReply
	err := parse(b, 1, func(f field) error {
		switch f.number {
		case 2:
			return f.uint32(&r.usual.cpus)
		case 3:
			return f.uint64(&r.usual.memory)
		case 4:
			return f.uint32(&r.ceiling.cpus)
		case 5:
			return f.uint64(&r.ceiling.memory)
		case 6:
			return more(f, &r.granted, maxLabels, decodeSize)
		}
		return nil
	})
	return r, err
}

type limitReply struct {
	org       string
	most, now uint32
	owner     bool
}

func decodeLimit(b []byte) (limitReply, error) {
	var r limitReply
	err := parse(b, 1, func(f field) error {
		switch f.number {
		case 1:
			return f.id(&r.org)
		case 3:
			return f.uint32(&r.most)
		case 4:
			return f.uint32(&r.now)
		case 5:
			return f.bool(&r.owner)
		}
		return nil
	})
	return r, err
}

// machineSpec is what somebody asked for. Of variables, secrets and logins it only keeps
// how many there are.
type machineSpec struct {
	version  uint32
	size     string
	labels   map[string]string
	isolated bool
	egress   []string

	based, assigned                                        bool
	networks, env, connections, agents, secrets, afterBoot int
}

func decodeSpec(b []byte, depth int) (machineSpec, error) {
	var s machineSpec
	err := parse(b, depth, func(f field) error {
		switch f.number {
		case 1:
			return f.uint32(&s.version)
		case 2:
			return f.there(&s.based)
		case 3:
			return f.id(&s.size)
		case 4:
			return f.label(&s.labels)
		case 5:
			return f.tallyText(&s.networks)
		case 6:
			return f.bool(&s.isolated)
		case 7:
			return more(f, &s.egress, maxEgress, decodeText)
		case 8:
			return f.tally(&s.env)
		case 9:
			return f.tally(&s.connections)
		case 10:
			return f.tallyText(&s.agents)
		case 11:
			var user string
			err := f.id(&user)
			s.assigned = user != ""
			return err
		case 12:
			return f.tallyText(&s.secrets)
		case 13:
			return f.tallyText(&s.afterBoot)
		}
		return nil
	})
	return s, err
}

type machine struct {
	id, name, status string
	org, payer       string // the org that sees it, and the one that pays for it
	region, os       string
	failure          string
	size             machineSize
	created          int64 // seconds
	deleteAt         int64 // milliseconds, 0 without a timer
	suspendAfter     uint32
	hibernateAfter   uint32
	isolated, noSSH  bool
	copied           bool // a fork, or made from a snapshot
	networks         int
	egress           []string
	labels           map[string]string
	spec, born       *machineSpec // as it is now, and as it was at the create
}

func decodeMachine(b []byte, depth int) (machine, error) {
	var m machine
	err := parse(b, depth, func(f field) error {
		switch f.number {
		case 1:
			return f.id(&m.id)
		case 2:
			return f.text(&m.name, maxText)
		case 5:
			return f.id(&m.status)
		case 8:
			return f.uint32(&m.suspendAfter)
		case 13:
			return f.uint32(&m.hibernateAfter)
		case 15:
			return f.uint32(&m.size.cpus)
		case 16:
			return f.uint64(&m.size.memory)
		case 17:
			return f.int64(&m.created)
		case 22:
			return f.id(&m.org)
		case 23:
			return f.id(&m.payer)
		case 24:
			return f.there(&m.copied)
		case 25:
			return f.tallyText(&m.networks)
		case 26:
			return f.bool(&m.isolated)
		case 28:
			return more(f, &m.egress, maxEgress, decodeText)
		case 30:
			return f.int64(&m.deleteAt)
		case 34:
			return f.label(&m.labels)
		case 35:
			return only(f, &m.spec, decodeSpec)
		case 36:
			return only(f, &m.born, decodeSpec)
		case 41:
			return f.bool(&m.noSSH)
		case 42:
			return f.id(&m.region)
		case 43:
			return f.id(&m.os)
		case 47:
			return f.text(&m.failure, maxText)
		}
		return nil
	})
	return m, err
}

func decodeOneMachine(b []byte) (machine, error) { return decodeMachine(b, 1) }

type createReply struct {
	id, name, status string
	machine          *machine
}

func decodeCreated(b []byte) (createReply, error) {
	var r createReply
	err := parse(b, 1, func(f field) error {
		switch f.number {
		case 1:
			return f.id(&r.id)
		case 2:
			return f.text(&r.name, maxText)
		case 6:
			return f.id(&r.status)
		case 9:
			return only(f, &r.machine, decodeMachine)
		}
		return nil
	})
	return r, err
}

// peerCount says how many machines the org has in another region.
type peerCount struct {
	region string
	count  uint64
}

func decodePeer(b []byte, depth int) (peerCount, error) {
	var p peerCount
	err := parse(b, depth, func(f field) error {
		switch f.number {
		case 1:
			return f.id(&p.region)
		case 2:
			return f.uint64(&p.count)
		}
		return nil
	})
	return p, err
}

type rowsReply struct {
	machines  []machine
	elsewhere []peerCount
}

func decodeRows(b []byte) (rowsReply, error) {
	var r rowsReply
	err := parse(b, 1, func(f field) error {
		switch f.number {
		case 1:
			return more(f, &r.machines, maxRows, decodeMachine)
		case 2:
			var hostKey string
			return f.text(&hostKey, maxText)
		case 3:
			return more(f, &r.elsewhere, maxRegions, decodePeer)
		}
		return f.unknown() // it could say that more rows follow
	})
	return r, err
}

// decodeNothing wants a message without any field.
func decodeNothing(b []byte) (struct{}, error) {
	return struct{}{}, parse(b, 1, field.unknown)
}

// output is one message of a running command. Only one that says how the command ended, or
// one without any field at all, can be its end.
type output struct {
	data    []byte
	stderr  bool
	exit    int32
	hasExit bool
}

func decodeOutput(b []byte) (output, error) {
	var o output
	err := parse(b, 1, func(f field) error {
		switch f.number {
		case 1:
			return f.bytes(&o.data)
		case 6:
			o.hasExit = true
			return f.int32(&o.exit)
		case 10:
			return f.bool(&o.stderr)
		}
		return nil
	})
	return o, err
}

const plainFile = 1 // the type of a regular file

type fileEntry struct {
	name, path   []byte
	kind, target uint32
	size         uint64
	mode         uint32
}

func decodeEntry(b []byte, depth int) (fileEntry, error) {
	var e fileEntry
	err := parse(b, depth, func(f field) error {
		switch f.number {
		case 1:
			return f.bytes(&e.name)
		case 2:
			return f.bytes(&e.path)
		case 3:
			return f.uint32(&e.kind)
		case 4:
			return f.uint32(&e.target)
		case 5:
			return f.uint64(&e.size)
		case 6:
			return f.uint32(&e.mode)
		}
		return nil
	})
	return e, err
}

// piece is one message of a download.
type piece struct {
	entry *fileEntry
	data  []byte
	last  bool
	total uint64
}

func decodePiece(b []byte) (piece, error) {
	var p piece
	err := parse(b, 1, func(f field) error {
		switch f.number {
		case 1:
			return only(f, &p.entry, decodeEntry)
		case 2:
			return f.bytes(&p.data)
		case 3:
			return f.bool(&p.last)
		case 4:
			return f.uint64(&p.total)
		}
		return nil
	})
	return p, err
}

type writeReply struct {
	written uint64
	entry   *fileEntry
}

func decodeWritten(b []byte) (writeReply, error) {
	var r writeReply
	err := parse(b, 1, func(f field) error {
		switch f.number {
		case 1:
			return f.uint64(&r.written)
		case 2:
			return only(f, &r.entry, decodeEntry)
		}
		return nil
	})
	return r, err
}
