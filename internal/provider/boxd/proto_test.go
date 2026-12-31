package boxd

import (
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

// node is one message by the field names of the vendor. Texts are string, bytes are []byte,
// numbers are int64 or uint64, and a map is a map[string]string.
type node = map[string]any

type protoField struct {
	name, kind                string
	number                    uint64
	repeated, optional, table bool
}

type protoCall struct {
	in, out             string
	inStream, outStream bool
}

// vendor is what testdata/api.proto declares. The codec below follows it and nothing else, so
// that it can't share a mistake with wire.go.
type vendor struct {
	messages map[string][]protoField
	enums    map[string]map[string]uint64
	calls    map[string]protoCall
}

func readVendor(t testing.TB) *vendor {
	t.Helper()
	raw, err := os.ReadFile("testdata/api.proto")
	if err != nil {
		t.Fatal(err)
	}
	text := regexp.MustCompile(`//[^\n]*`).ReplaceAllString(string(raw), "")
	v := &vendor{messages: map[string][]protoField{}, enums: map[string]map[string]uint64{}, calls: map[string]protoCall{}}
	for _, m := range regexp.MustCompile(`rpc (\w+)\((stream )?(\w+)\) returns \((stream )?(\w+)\);`).FindAllStringSubmatch(text, -1) {
		v.calls[m[1]] = protoCall{in: m[3], out: m[5], inStream: m[2] != "", outStream: m[4] != ""}
	}
	number := func(s string) uint64 {
		n, err := strconv.ParseUint(s, 10, 32)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	// A oneof only groups fields, so its own braces can go.
	text = regexp.MustCompile(`(?s)oneof \w+ \{(.*?)\}`).ReplaceAllString(text, "$1")
	for _, m := range regexp.MustCompile(`(?s)(message|enum) (\w+)\s*\{(.*?)\}`).FindAllStringSubmatch(text, -1) {
		if m[1] == "enum" {
			v.enums[m[2]] = map[string]uint64{}
			for _, f := range regexp.MustCompile(`(\w+)\s*=\s*(\d+);`).FindAllStringSubmatch(m[3], -1) {
				v.enums[m[2]][f[1]] = number(f[2])
			}
			continue
		}
		fields := []protoField{}
		for line := range strings.SplitSeq(m[3], ";") {
			if line = strings.TrimSpace(line); line == "" || strings.HasPrefix(line, "reserved") {
				continue
			}
			f := regexp.MustCompile(`^(repeated |optional )?\s*(map<string, string>|\w+)\s+(\w+)\s*=\s*(\d+)(\s*\[[^\]]*\])?$`).FindStringSubmatch(line)
			if f == nil {
				t.Fatalf("%s: can't read %q", m[2], line)
			}
			fields = append(fields, protoField{name: f[3], kind: f[2], number: number(f[4]), repeated: f[1] == "repeated ", optional: f[1] == "optional ", table: strings.HasPrefix(f[2], "map<")})
		}
		slices.SortFunc(fields, func(a, b protoField) int { return int(a.number) - int(b.number) })
		v.messages[m[2]] = fields
	}
	return v
}

func uvarint(n uint64) []byte {
	var out []byte
	for n >= 0x80 {
		out = append(out, byte(n)|0x80)
		n >>= 7
	}
	return append(out, byte(n))
}

func delimited(number uint64, b []byte) []byte {
	return slices.Concat(uvarint(number<<3|2), uvarint(uint64(len(b))), b)
}

// encode writes one message the way an official encoder does: in the order of the numbers,
// without a zero, but with each optional field that is there.
func (v *vendor) encode(message string, n node) []byte {
	fields, ok := v.messages[message]
	if !ok {
		panic("the vendor has no message " + message)
	}
	known := 0
	var out []byte
	for _, f := range fields {
		value, there := n[f.name]
		if !there {
			continue
		}
		known++
		switch {
		case f.table:
			table, ok := value.(map[string]string)
			if !ok {
				panic(f.name + " wants a table")
			}
			for _, k := range slices.Sorted(maps.Keys(table)) {
				out = append(out, delimited(f.number, slices.Concat(delimited(1, []byte(k)), delimited(2, []byte(table[k]))))...)
			}
		case f.repeated:
			switch list := value.(type) {
			case []string:
				for _, s := range list {
					out = append(out, delimited(f.number, []byte(s))...)
				}
			case []node:
				for _, m := range list {
					out = append(out, delimited(f.number, v.encode(f.kind, m))...)
				}
			default:
				panic(f.name + " wants a list")
			}
		default:
			out = append(out, v.scalar(f, n)...)
		}
	}
	if known != len(n) {
		panic(fmt.Sprintf("%s has no field for all of %v", message, slices.Sorted(maps.Keys(n))))
	}
	return out
}

// scalar writes the field f of n, which holds one value.
func (v *vendor) scalar(f protoField, n node) []byte {
	varint := func(x uint64) []byte {
		if x == 0 && !f.optional {
			return nil
		}
		return slices.Concat(uvarint(f.number<<3), uvarint(x))
	}
	text := func(b []byte) []byte {
		if len(b) == 0 && !f.optional {
			return nil
		}
		return delimited(f.number, b)
	}
	switch x := n[f.name].(type) {
	case string:
		if f.kind == "string" {
			return text([]byte(x))
		}
	case []byte:
		if f.kind == "bytes" {
			return text(x)
		}
	case bool:
		if f.kind == "bool" && x {
			return varint(1)
		} else if f.kind == "bool" {
			return varint(0)
		}
	case int:
		switch f.kind {
		case "int32", "int64", "uint32", "uint64":
			return varint(uint64(int64(x)))
		}
		if v.enums[f.kind] != nil {
			return varint(uint64(x))
		}
	case int64:
		if f.kind == "int64" {
			return varint(uint64(x))
		}
	case uint64:
		if f.kind == "uint64" || f.kind == "uint32" && x <= math.MaxUint32 {
			return varint(x)
		}
	case float64:
		if f.kind == "double" {
			return binary.LittleEndian.AppendUint64(uvarint(f.number<<3|1), math.Float64bits(x))
		}
	case node:
		if v.messages[f.kind] != nil {
			return delimited(f.number, v.encode(f.kind, x))
		}
	}
	panic(fmt.Sprintf("%s is a %s, not a %T", f.name, f.kind, n[f.name]))
}

// decode reads one message. strict refuses a field that the vendor doesn't have.
func (v *vendor) decode(message string, b []byte, strict bool) (node, error) {
	out := node{}
	next := func() (uint64, error) {
		n, shift := uint64(0), 0
		for i, c := range b {
			if i == 10 || i == 9 && c > 1 {
				break
			}
			n |= uint64(c&0x7f) << shift
			if shift += 7; c < 0x80 {
				b = b[i+1:]
				return n, nil
			}
		}
		return 0, fmt.Errorf("%s: a broken varint", message)
	}
	for len(b) > 0 {
		tag, err := next()
		if err != nil {
			return nil, err
		}
		var number uint64
		var chunk []byte
		switch tag & 7 {
		case 0:
			if number, err = next(); err != nil {
				return nil, err
			}
		case 1, 2, 5:
			size := map[uint64]uint64{1: 8, 5: 4}[tag&7]
			if size == 0 {
				if size, err = next(); err != nil {
					return nil, err
				}
			}
			if size > uint64(len(b)) {
				return nil, fmt.Errorf("%s: field %d ends early", message, tag>>3)
			}
			chunk, b = b[:size], b[size:]
		default:
			return nil, fmt.Errorf("%s: wire type %d", message, tag&7)
		}
		i := slices.IndexFunc(v.messages[message], func(f protoField) bool { return f.number == tag>>3 })
		if i < 0 {
			if strict {
				return nil, fmt.Errorf("%s has no field %d", message, tag>>3)
			}
			continue
		}
		if err := v.put(out, v.messages[message][i], tag&7, number, chunk, strict); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (v *vendor) put(out node, f protoField, wire, number uint64, chunk []byte, strict bool) error {
	want := uint64(0)
	if f.kind == "string" || f.kind == "bytes" || f.table || v.messages[f.kind] != nil {
		want = 2
	} else if f.kind == "double" {
		want = 1
	}
	if wire != want {
		return fmt.Errorf("%s has wire type %d", f.name, wire)
	}
	_, twice := out[f.name]
	if twice && !f.repeated && !f.table {
		return fmt.Errorf("%s comes twice", f.name)
	}
	switch {
	case f.table:
		entry, err := entryOf(chunk)
		if err != nil {
			return err
		}
		table, _ := out[f.name].(map[string]string)
		if table == nil {
			table = map[string]string{}
			out[f.name] = table
		}
		table[entry[0]] = entry[1]
	case v.messages[f.kind] != nil:
		m, err := v.decode(f.kind, chunk, strict)
		if err != nil {
			return err
		}
		if !f.repeated {
			out[f.name] = m
			return nil
		}
		list, _ := out[f.name].([]node)
		out[f.name] = append(list, m)
	case f.kind == "string":
		if !utf8.Valid(chunk) {
			return fmt.Errorf("%s is not UTF-8", f.name)
		}
		if !f.repeated {
			out[f.name] = string(chunk)
			return nil
		}
		list, _ := out[f.name].([]string)
		out[f.name] = append(list, string(chunk))
	case f.kind == "bytes":
		out[f.name] = slices.Clone(chunk)
	case f.kind == "double":
		out[f.name] = math.Float64frombits(binary.LittleEndian.Uint64(chunk))
	case f.kind == "bool":
		out[f.name] = number != 0
	case f.kind == "int32", f.kind == "int64":
		out[f.name] = int64(number)
	default:
		out[f.name] = number
	}
	return nil
}

// entryOf reads a map entry: a message with the key in field 1 and the value in field 2.
func entryOf(b []byte) ([2]string, error) {
	pair := &vendor{messages: map[string][]protoField{"entry": {{name: "key", kind: "string", number: 1}, {name: "value", kind: "string", number: 2}}}}
	n, err := pair.decode("entry", b, true)
	if err != nil {
		return [2]string{}, err
	}
	key, _ := n["key"].(string)
	value, _ := n["value"].(string)
	return [2]string{key, value}, nil
}

// TestVendorFile: a test that reads an empty document would prove nothing.
func TestVendorFile(t *testing.T) {
	v := readVendor(t)
	if len(v.calls) != 12 || len(v.messages) != 41 || len(v.messages["GetVmResponse"]) != 47 || v.enums["FsEntryType"]["FS_ENTRY_TYPE_FILE"] != 1 {
		t.Errorf("%d calls, %d messages, %d fields of a machine, enums %v", len(v.calls), len(v.messages), len(v.messages["GetVmResponse"]), v.enums)
	}
	for name, c := range v.calls {
		if v.messages[c.in] == nil || v.messages[c.out] == nil {
			t.Errorf("%s: %+v names a message that is not here", name, c)
		}
	}
	if f := v.messages["MachineSpecBase"]; len(f) != 2 || f[1].name != "snapshot" {
		t.Errorf("a oneof: %+v", f)
	}
}
