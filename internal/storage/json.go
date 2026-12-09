package storage

import "encoding/json"

func evJSON(v any) ([]byte, error) {
	return json.Marshal(v)
}
