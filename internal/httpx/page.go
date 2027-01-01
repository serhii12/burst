package httpx

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"unicode"

	"github.com/serhii12/burst/internal/provider"
)

// Cursor is the field of a list reply that names the next page. It tells a null,
// which ends a list, from a field that is missing, which proves nothing.
type Cursor struct {
	Next string
	sent bool
}

// An empty string is no cursor and no clear end either.
func (c *Cursor) UnmarshalJSON(b []byte) error {
	*c = Cursor{sent: true}
	if string(b) == "null" {
		return nil
	}
	if err := json.Unmarshal(b, &c.Next); err != nil {
		return err
	}
	if c.Next == "" {
		return errors.New("the cursor is empty")
	}
	return nil
}

type Pages struct {
	Provider string
	seen     map[string]bool
}

func (p *Pages) After(c Cursor, rows bool) (string, error) {
	switch {
	case !rows || !c.sent:
		return "", p.Broken("incomplete_page", "a page has no rows field or no cursor field")
	case c.Next == "":
		return "", nil
	case p.seen[c.Next]:
		return "", p.Broken("repeated_cursor", "the list runs in a circle")
	}
	if p.seen == nil {
		p.seen = map[string]bool{}
	}
	p.seen[c.Next] = true
	return c.Next, nil
}

// Keys are the names in one JSON object. encoding/json ignores their case and
// lets the last of two equal names win, so a second one hides the first.
type Keys map[string]bool

func (k Keys) Add(name string) error { return k.exact(fold(name)) }

func (k Keys) exact(name string) error {
	if k[name] {
		return errors.New("an object has the same name twice")
	}
	k[name] = true
	return nil
}

// fold maps each letter to the smallest one that encoding/json takes for equal. So two
// names fold to the same text exactly when strings.EqualFold holds for them.
func fold(name string) string {
	return strings.Map(func(r rune) rune {
		least := r
		for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
			least = min(least, next)
		}
		return least
	}, name)
}

const maxDepth = 64

// In labels of the user, "Env" and "env" are two names.
func Unambiguous(raw []byte) error {
	return UnambiguousBut(raw, func(path []string) bool {
		last := path[len(path)-1]
		return last == "labels" || last == "metadata"
	})
}

// UnambiguousBut asks for each object below the top whether its names may differ in case alone. Names
// that are the same to the letter are always refused.
func UnambiguousBut(raw []byte, free func(path []string) bool) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // a huge number is no reason to refuse a reply
	if err := distinct(dec, free, nil); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("something follows the JSON value")
	}
	return nil
}

func distinct(dec *json.Decoder, free func(path []string) bool, path []string) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	open, nested := tok.(json.Delim)
	if !nested {
		return nil
	}
	if len(path) == maxDepth {
		return errors.New("the JSON value is nested too deeply")
	}
	names := Keys{}
	add := names.Add
	if len(path) > 0 && free(path) {
		add = names.exact
	}
	for dec.More() {
		name := ""
		if open == '{' {
			key, err := dec.Token()
			if err != nil {
				return err
			}
			name, _ = key.(string)
			if err := add(name); err != nil {
				return err
			}
		}
		if err := distinct(dec, free, append(path, name)); err != nil {
			return err
		}
	}
	_, err = dec.Token()
	return err
}

func (p *Pages) Broken(code, text string) error {
	return &provider.Fault{Provider: p.Provider, Op: "list", Code: code, Err: errors.New(text)}
}
