package cursor

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"
)

type Page struct {
	Time  time.Time `json:"t"`
	ID    string    `json:"i"`
	Scope string    `json:"s"`
}

func Encode(t time.Time, id, scope string) string {
	data, _ := json.Marshal(Page{t, id, scope})
	return base64.RawURLEncoding.EncodeToString(data)
}

func Decode(value, scope string) (Page, error) {
	if len(value) > 1024 {
		return Page{}, errors.New("invalid cursor")
	}
	data, err := base64.RawURLEncoding.DecodeString(value)
	var p Page
	if err != nil || json.Unmarshal(data, &p) != nil || p.Scope != scope || p.Time.IsZero() {
		return Page{}, errors.New("invalid cursor")
	}
	return p, nil
}
