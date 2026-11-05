package main

import (
	"math"
	"testing"
)

func TestSelectedInstrumentPrecisions(t *testing.T) {
	selected, err := selectedInstrumentPrecisions("xauusd")
	if err != nil {
		t.Fatalf("selectedInstrumentPrecisions returned error: %v", err)
	}
	if len(selected) != 1 || selected["XAUUSD"] != 3 {
		t.Fatalf("unexpected selection: %#v", selected)
	}
}

func TestVolumeRawToUnits(t *testing.T) {
	raw := math.Float32bits(1.25)
	got, err := volumeRawToUnits(raw)
	if err != nil {
		t.Fatalf("volumeRawToUnits returned error: %v", err)
	}
	if got != 1_250_000 {
		t.Fatalf("got %d, want 1250000", got)
	}
}
