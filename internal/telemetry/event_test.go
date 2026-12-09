package telemetry

import "testing"

func TestParseAcceptsSyntheticReading(t *testing.T) {
	raw := []byte(`{"schema_version":1,"device_id":"SYN-PU-001","sequence":1042,"timestamp":"2026-11-18T10:00:00Z","measurements":{"voltage_v":480.2,"current_a":125.4,"power_kw":60.2,"temperature_c":48.7},"status":"NORMAL"}`)
	ev, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Key() != "SYN-PU-001/1042" {
		t.Fatalf("key %s", ev.Key())
	}
}

func TestParseRejects(t *testing.T) {
	cases := []string{
		`{`,
		`{"schema_version":2,"device_id":"SYN-PU-001","sequence":1,"timestamp":"2026-11-18T10:00:00Z","measurements":{"voltage_v":1,"current_a":1,"power_kw":1,"temperature_c":1},"status":"NORMAL"}`,
		`{"schema_version":1,"device_id":"bad id","sequence":1,"timestamp":"2026-11-18T10:00:00Z","measurements":{"voltage_v":1,"current_a":1,"power_kw":1,"temperature_c":1},"status":"NORMAL"}`,
		`{"schema_version":1,"device_id":"SYN-PU-001","sequence":-1,"timestamp":"2026-11-18T10:00:00Z","measurements":{"voltage_v":1,"current_a":1,"power_kw":1,"temperature_c":1},"status":"NORMAL"}`,
		`{"schema_version":1,"device_id":"SYN-PU-001","sequence":1,"timestamp":"yesterday","measurements":{"voltage_v":1,"current_a":1,"power_kw":1,"temperature_c":1},"status":"NORMAL"}`,
		`{"schema_version":1,"device_id":"SYN-PU-001","sequence":1,"timestamp":"2026-11-18T10:00:00Z","measurements":{"voltage_v":1,"current_a":1,"power_kw":1,"temperature_c":1},"status":"DOWN"}`,
		`{"schema_version":1,"device_id":"SYN-PU-001","sequence":1,"timestamp":"2026-11-18T10:00:00Z","measurements":{"voltage_v":1001,"current_a":1,"power_kw":1,"temperature_c":1},"status":"NORMAL"}`,
	}
	for _, raw := range cases {
		if _, err := Parse([]byte(raw)); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
}
