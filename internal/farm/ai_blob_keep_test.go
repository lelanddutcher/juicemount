package farm

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/derivatives"
)

func sampleMedia(hash string) LoupeMedia {
	cs := "bt709"
	return LoupeMedia{
		Filename:   "clip.mov",
		Type:       "video",
		Codec:      "prores",
		DurationMs: 4200,
		Width:      1920,
		Height:     1080,
		FPS:        24,
		ColorSpace: &cs,
		LogFormat:  nil,
		HashXXH3:   hash,
	}
}

func sampleTranscript() *LoupeTranscript {
	return &LoupeTranscript{
		Language: "en",
		Model:    "whisper.cpp/base.en",
		Segments: []LoupeTranscriptSeg{
			{StartMs: 0, EndMs: 1500, Text: "Hello <world> & friends"},
		},
	}
}

// TestEditAIBlobPreservesUnknownKeysAndFormatting verifies that unknown keys
// at top level and inside media, ai, faces, scene_embeddings, and
// ai_provider_summary survive transcript updates verbatim (including >53-bit
// numbers, HTML chars, Unicode escapes, and formatting styles).
func TestEditAIBlobPreservesUnknownKeysAndFormatting(t *testing.T) {
	const existing = `{
  "logger_version": 2,
  "schema_version": "1.1",
  "indexed_at": "2026-08-01T00:00:00Z",
  "other_tool": {"title": "Morning <light> & fog", "big": 9007199254740993, "huge": 12345678901234567890, "exp": 1e400, "caf": "caf\u00e9"},
  "media": {
    "filename": "old.mov",
    "type": "video",
    "codec": "h264",
    "duration_ms": 1000,
    "width": 1280,
    "height": 720,
    "fps": 30,
    "color_space": null,
    "log_format": "slog3",
    "hash_xxh3": "oldhash",
    "camera_meta": {"serial": "CAM-99", "tc_id": 9007199254740993}
  },
  "ai": {
    "image_embedding_global": "AAAA",
    "scene_embeddings": [{"t_ms": 0, "embedding": "BBBB", "future_score": 12345678901234567890, "future_exp": 1e400}],
    "faces": [{"cluster_id": "c1", "t_ms": 100, "bbox": [0.1, 0.2, 0.3, 0.4], "confidence": 0.9, "landmarks": [1, 2, 3], "future_exp": 1e400}],
    "chapters": [{"start_ms": 0, "title": "Intro <1>"}],
    "ai_provider_summary": {"faces": "on-device", "chapters": "tool-v2"}
  }
}`

	out, err := editAIBlob(nil, []byte(existing), derivatives.AIBlobName, sampleMedia("newhash"), sampleTranscript(), "2026-12-30T00:00:00Z")
	if err != nil {
		t.Fatalf("editAIBlob: %v", err)
	}
	gotStr := string(out)

	// Byte-for-byte preservation of unknown values and untouched sub-kinds.
	for _, needle := range []string{
		`"other_tool": {"title": "Morning <light> & fog", "big": 9007199254740993, "huge": 12345678901234567890, "exp": 1e400, "caf": "caf\u00e9"}`,
		`"camera_meta": {"serial": "CAM-99", "tc_id": 9007199254740993}`,
		`"scene_embeddings": [{"t_ms": 0, "embedding": "BBBB", "future_score": 12345678901234567890, "future_exp": 1e400}]`,
		`"faces": [{"cluster_id": "c1", "t_ms": 100, "bbox": [0.1, 0.2, 0.3, 0.4], "confidence": 0.9, "landmarks": [1, 2, 3], "future_exp": 1e400}]`,
		`"chapters": [{"start_ms": 0, "title": "Intro <1>"}]`,
	} {
		if !strings.Contains(gotStr, needle) {
			t.Errorf("lost verbatim snippet %s\ngot:\n%s", needle, gotStr)
		}
	}

	// Verify semantic decode of known fields.
	var top map[string]json.RawMessage
	if err := json.Unmarshal(out, &top); err != nil {
		t.Fatalf("invalid output JSON: %v\n%s", err, gotStr)
	}
	if _, bad := top["loupe_version"]; bad {
		t.Errorf("current blob must not carry loupe_version: %s", gotStr)
	}
	if string(top["logger_version"]) != "2" {
		t.Errorf("logger_version = %s, want 2", top["logger_version"])
	}
	if string(top["schema_version"]) != `"1.1"` {
		t.Errorf("schema_version = %s, want \"1.1\"", top["schema_version"])
	}
	if string(top["indexed_at"]) != `"2026-12-30T00:00:00Z"` {
		t.Errorf("indexed_at = %s", top["indexed_at"])
	}

	var doc LoupeJSON
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("unmarshal LoupeJSON: %v", err)
	}
	if doc.Media.HashXXH3 != "newhash" || doc.Media.Codec != "prores" || doc.Media.ColorSpace == nil || *doc.Media.ColorSpace != "bt709" || doc.Media.LogFormat != nil {
		t.Errorf("media not updated per Rule B: %+v", doc.Media)
	}
	if doc.AI == nil || doc.AI.Transcript == nil || len(doc.AI.Transcript.Segments) != 1 || doc.AI.Transcript.Segments[0].Text != "Hello <world> & friends" {
		t.Errorf("transcript missing or wrong: %+v", doc.AI)
	}
	if doc.AI.AIProviderSummary["faces"] != "on-device" || doc.AI.AIProviderSummary["chapters"] != "tool-v2" || doc.AI.AIProviderSummary["transcript"] != "whisper.cpp/base.en" {
		t.Errorf("ai_provider_summary = %+v", doc.AI.AIProviderSummary)
	}
}

// TestEditAIBlobFormattingVariants exercises compact, spaced, and CRLF/tab inputs
// as well as legacy-only blobs keeping loupe_version.
func TestEditAIBlobFormattingVariants(t *testing.T) {
	cases := []struct {
		name       string
		target     string
		legacy     string
		current    string
		wantVerKey string
		dropVerKey string
	}{
		{
			name:       "one line current",
			target:     derivatives.AIBlobName,
			current:    `{"logger_version":1,"schema_version":"1.0","ext":12345678901234567890,"ai":{"custom":true}}`,
			wantVerKey: "logger_version",
			dropVerKey: "loupe_version",
		},
		{
			name:       "tabs and CRLF legacy",
			target:     derivatives.AIBlobNameLegacy,
			legacy:     "{\r\n\t\"loupe_version\": 1,\r\n\t\"schema_version\": \"1.0\",\r\n\t\"ext\": 9007199254740993\r\n}\r\n",
			wantVerKey: "loupe_version",
			dropVerKey: "logger_version",
		},
		{
			name:       "legacy with stray logger_version normalized to loupe_version",
			target:     derivatives.AIBlobNameLegacy,
			legacy:     `{"logger_version":3,"ext":"keep"}`,
			wantVerKey: "loupe_version",
			dropVerKey: "logger_version",
		},
		{
			name:       "current with stray loupe_version normalized to logger_version",
			target:     derivatives.AIBlobName,
			current:    `{"loupe_version":1,"ext":"keep","ai":null,"media":null}`,
			wantVerKey: "logger_version",
			dropVerKey: "loupe_version",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var leg, cur []byte
			if tc.legacy != "" {
				leg = []byte(tc.legacy)
			}
			if tc.current != "" {
				cur = []byte(tc.current)
			}
			out, err := editAIBlob(leg, cur, tc.target, sampleMedia("h1"), sampleTranscript(), "2026-12-30T00:00:00Z")
			if err != nil {
				t.Fatalf("editAIBlob: %v", err)
			}
			var m map[string]json.RawMessage
			if err := json.Unmarshal(out, &m); err != nil {
				t.Fatalf("invalid JSON: %v\n%s", err, out)
			}
			if _, ok := m[tc.wantVerKey]; !ok {
				t.Errorf("missing %s in %s", tc.wantVerKey, out)
			}
			if _, bad := m[tc.dropVerKey]; bad {
				t.Errorf("must not contain %s in %s", tc.dropVerKey, out)
			}
			if _, ok := m["ext"]; !ok {
				t.Errorf("lost unknown key ext in %s", out)
			}
		})
	}
}

// TestEditAIBlobTransitionalDualMerge verifies that when BOTH ai.loupe.json and
// ai.logger.json exist, unknown top-level/media/ai keys and legacy-only sub-kinds
// survive into ai.logger.json while ai.logger.json wins conflicts.
func TestEditAIBlobTransitionalDualMerge(t *testing.T) {
	legacy := `{
  "loupe_version": 1,
  "schema_version": "1.0",
  "legacy_only_top": {"n": 9007199254740993},
  "shared_top": "from-legacy",
  "media": {"filename": "old.mov", "legacy_media_ext": "keep-me", "shared_media_ext": "old"},
  "ai": {
    "image_embedding_global": "EMB-LEGACY",
    "scene_embeddings": [{"t_ms": 500, "embedding": "SC1", "extra": 12345678901234567890}],
    "faces": [{"cluster_id": "c1", "t_ms": 100, "bbox": [0, 0, 1, 1], "confidence": 0.9, "tag": "vip"}],
    "legacy_ai_ext": [1, 2, 3],
    "shared_ai_ext": "old",
    "ai_provider_summary": {"faces": "on-device", "shared_prov": "legacy-prov"}
  }
}`
	current := `{
  "logger_version": 1,
  "schema_version": "1.0",
  "current_only_top": "cur",
  "shared_top": "from-current",
  "media": {"filename": "cur.mov", "shared_media_ext": "new"},
  "ai": {
    "image_embedding_global": null,
    "scene_embeddings": [],
    "faces": null,
    "shared_ai_ext": "new",
    "current_ai_ext": {"ok": true},
    "ai_provider_summary": {"shared_prov": "current-prov"}
  }
}`

	out, err := editAIBlob([]byte(legacy), []byte(current), derivatives.AIBlobName, sampleMedia("h2"), sampleTranscript(), "2026-12-30T00:00:00Z")
	if err != nil {
		t.Fatalf("editAIBlob dual merge: %v", err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(out, &top); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, out)
	}
	if string(top["legacy_only_top"]) != `{"n": 9007199254740993}` {
		t.Errorf("legacy_only_top = %s", top["legacy_only_top"])
	}
	if string(top["current_only_top"]) != `"cur"` {
		t.Errorf("current_only_top = %s", top["current_only_top"])
	}
	if string(top["shared_top"]) != `"from-current"` {
		t.Errorf("shared_top = %s, want current to win", top["shared_top"])
	}

	var mediaMap map[string]json.RawMessage
	if err := json.Unmarshal(top["media"], &mediaMap); err != nil {
		t.Fatalf("media: %v", err)
	}
	if string(mediaMap["legacy_media_ext"]) != `"keep-me"` || string(mediaMap["shared_media_ext"]) != `"new"` {
		t.Errorf("media extensions = %v", mediaMap)
	}

	var aiMap map[string]json.RawMessage
	if err := json.Unmarshal(top["ai"], &aiMap); err != nil {
		t.Fatalf("ai: %v", err)
	}
	if string(aiMap["image_embedding_global"]) != `"EMB-LEGACY"` {
		t.Errorf("image_embedding_global = %s", aiMap["image_embedding_global"])
	}
	if !strings.Contains(string(aiMap["scene_embeddings"]), `"extra": 12345678901234567890`) {
		t.Errorf("scene_embeddings lost legacy data: %s", aiMap["scene_embeddings"])
	}
	if !strings.Contains(string(aiMap["faces"]), `"tag": "vip"`) {
		t.Errorf("faces lost legacy data: %s", aiMap["faces"])
	}
	if string(aiMap["legacy_ai_ext"]) != `[1, 2, 3]` || string(aiMap["shared_ai_ext"]) != `"new"` || string(aiMap["current_ai_ext"]) != `{"ok": true}` {
		t.Errorf("ai extensions wrong: %s", top["ai"])
	}
	var sum map[string]string
	if err := json.Unmarshal(aiMap["ai_provider_summary"], &sum); err != nil {
		t.Fatalf("summary: %v", err)
	}
	if sum["faces"] != "on-device" || sum["shared_prov"] != "current-prov" || sum["transcript"] != "whisper.cpp/base.en" {
		t.Errorf("ai_provider_summary = %+v", sum)
	}
}

// TestEditAIBlobRefusesCorruptInputs verifies fail-closed parsing: empty,
// truncated, non-object, duplicate-key, or wrong-typed blobs return errors
// instead of producing an empty replacement bundle.
func TestEditAIBlobRefusesCorruptInputs(t *testing.T) {
	badInputs := map[string]string{
		"empty":              "",
		"truncated":          `{"logger_version": 1, "ai": {`,
		"array":              `[1, 2]`,
		"string":             `"hello"`,
		"null":               `null`,
		"two documents":      `{"logger_version":1} {"logger_version":2}`,
		"utf8 bom":           "\ufeff{}",
		"duplicate ai":       `{"ai":{},"ai":{}}`,
		"duplicate media":    `{"media":{},"media":{}}`,
		"duplicate summary":  `{"ai":{"ai_provider_summary":{},"ai_provider_summary":{}}}`,
		"ai not object":      `{"ai":"corrupt"}`,
		"ai array":           `{"ai":[]}`,
		"media not object":   `{"media":123}`,
		"summary not object": `{"ai":{"ai_provider_summary":[]}}`,
		"faces not array":    `{"ai":{"faces":"bad"}}`,
		"scenes not array":   `{"ai":{"scene_embeddings":{}}}`,
		"bad logger_version": `{"logger_version":"one"}`,
		"bad loupe_version":  `{"loupe_version":[1]}`,
	}
	for name, raw := range badInputs {
		t.Run(name, func(t *testing.T) {
			if _, err := editAIBlob(nil, []byte(raw), derivatives.AIBlobName, sampleMedia("h"), sampleTranscript(), "2026-12-30T00:00:00Z"); err == nil {
				t.Errorf("editAIBlob(%s) unexpectedly succeeded", name)
			}
			// Also fail when the legacy file is corrupt beside a valid current file.
			if _, err := editAIBlob([]byte(raw), []byte(`{"logger_version":1}`), derivatives.AIBlobName, sampleMedia("h"), sampleTranscript(), "2026-12-30T00:00:00Z"); err == nil {
				t.Errorf("editAIBlob(corrupt legacy %s + valid current) unexpectedly succeeded", name)
			}
		})
	}
}

// TestEditAIBlobRefusesWrongTypedKnownFields (C1-1) verifies that wrong-typed
// values in known LoupeJSON fields fail closed with ErrNotAIBlob rather than
// emitting an un-decodable LoupeJSON document.
func TestEditAIBlobRefusesWrongTypedKnownFields(t *testing.T) {
	cases := map[string]string{
		"schema_version number":          `{"logger_version":1,"schema_version":123}`,
		"indexed_at number":              `{"logger_version":1,"indexed_at":123}`,
		"image_embedding_global number":  `{"logger_version":1,"ai":{"image_embedding_global":123}}`,
		"ai_provider_summary num value":  `{"logger_version":1,"ai":{"ai_provider_summary":{"faces":123}}}`,
		"ai_provider_summary obj value":  `{"logger_version":1,"ai":{"ai_provider_summary":{"faces":{}}}}`,
		"faces string element":           `{"logger_version":1,"ai":{"faces":["bad"]}}`,
		"faces bad confidence type":      `{"logger_version":1,"ai":{"faces":[{"cluster_id":"c1","t_ms":1,"bbox":[0,0,1,1],"confidence":"high"}]}}`,
		"scene_embeddings num element":   `{"logger_version":1,"ai":{"scene_embeddings":[123]}}`,
		"scene_embeddings bad t_ms type": `{"logger_version":1,"ai":{"scene_embeddings":[{"t_ms":"zero","embedding":"E"}]}}`,
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := editAIBlob(nil, []byte(raw), derivatives.AIBlobName, sampleMedia("h"), sampleTranscript(), "2026-12-30T00:00:00Z"); !errors.Is(err, ErrNotAIBlob) {
				t.Errorf("editAIBlob(%s): err=%v, want ErrNotAIBlob", name, err)
			}
			if _, err := editAIBlob([]byte(raw), []byte(`{"logger_version":1}`), derivatives.AIBlobName, sampleMedia("h"), sampleTranscript(), "2026-12-30T00:00:00Z"); !errors.Is(err, ErrNotAIBlob) {
				t.Errorf("editAIBlob(legacy %s + valid current): err=%v, want ErrNotAIBlob", name, err)
			}
		})
	}
}

// TestEditAIBlobRefusesDuplicateKeys (C1-2) verifies that duplicate keys in
// the top-level envelope, media, ai, or ai_provider_summary objects fail closed
// with ErrNotAIBlob instead of being duplicated in spliced output.
func TestEditAIBlobRefusesDuplicateKeys(t *testing.T) {
	cases := map[string]string{
		"duplicate logger_version":             `{"logger_version":1,"logger_version":2}`,
		"duplicate indexed_at":                 `{"logger_version":1,"indexed_at":"a","indexed_at":"b"}`,
		"duplicate schema_version":             `{"logger_version":1,"schema_version":"1.0","schema_version":""}`,
		"duplicate unknown top key":            `{"logger_version":1,"ext":1,"ext":2}`,
		"duplicate media filename":             `{"logger_version":1,"media":{"filename":"a.mov","filename":"b.mov"}}`,
		"duplicate ai transcript":              `{"logger_version":1,"ai":{"transcript":null,"transcript":null}}`,
		"duplicate ai faces":                   `{"logger_version":1,"ai":{"faces":[],"faces":[]}}`,
		"duplicate ai_provider_summary key":    `{"logger_version":1,"ai":{"ai_provider_summary":{"transcript":"a","transcript":"b"}}}`,
		"duplicate ai_provider_summary custom": `{"logger_version":1,"ai":{"ai_provider_summary":{"faces":"a","faces":"b"}}}`,
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := editAIBlob(nil, []byte(raw), derivatives.AIBlobName, sampleMedia("h"), sampleTranscript(), "2026-12-30T00:00:00Z"); !errors.Is(err, ErrNotAIBlob) {
				t.Errorf("editAIBlob(%s): err=%v, want ErrNotAIBlob", name, err)
			}
			if _, err := editAIBlob([]byte(raw), []byte(`{"logger_version":1}`), derivatives.AIBlobName, sampleMedia("h"), sampleTranscript(), "2026-12-30T00:00:00Z"); !errors.Is(err, ErrNotAIBlob) {
				t.Errorf("editAIBlob(legacy %s + valid current): err=%v, want ErrNotAIBlob", name, err)
			}
		})
	}
}

// TestLoadExistingAIMergedRefusesCorruptAndSymlink verifies that loadExistingAI
// / loadExistingAIMerged distinguish absent files from corrupt/hostile ones.
func TestLoadExistingAIMergedRefusesCorruptAndSymlink(t *testing.T) {
	mount := t.TempDir()
	const inode = 900123

	// Absent blob -> clean empty struct, nil error.
	got, err := loadExistingAIMerged(mount, inode)
	if err != nil {
		t.Fatalf("absent blob returned error: %v", err)
	}
	if got == nil {
		t.Fatal("absent blob returned nil LoupeAI")
	}

	blobDir := filepath.Join(mount, derivatives.DerivDirRel(inode))
	if err := os.MkdirAll(blobDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Corrupt JSON -> error, NOT empty bundle.
	blobPath := filepath.Join(blobDir, derivatives.AIBlobName)
	if err := os.WriteFile(blobPath, []byte(`{"logger_version": 1, "ai": {`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadExistingAIMerged(mount, inode); err == nil {
		t.Fatal("corrupt ai.logger.json silently returned nil error")
	}

	// Symlink -> error, NOT empty bundle.
	if err := os.Remove(blobPath); err != nil {
		t.Fatal(err)
	}
	secret := filepath.Join(t.TempDir(), "outside.json")
	if err := os.WriteFile(secret, []byte(`{"logger_version":1}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, blobPath); err != nil {
		t.Fatal(err)
	}
	if _, err := loadExistingAIMerged(mount, inode); err == nil {
		t.Fatal("symlinked ai.logger.json silently returned nil error")
	}
}

// writeFakeTranscriptTools creates tiny executable shell scripts standing in
// for ffprobe, ffmpeg, and whisper-cli so GenerateTranscript runs end-to-end
// without requiring real media binaries or a Whisper model.
func writeFakeTranscriptTools(t *testing.T) (ffprobe, ffmpeg, whisper, model string) {
	t.Helper()
	binDir := t.TempDir()
	ffprobe = filepath.Join(binDir, "ffprobe")
	ffmpeg = filepath.Join(binDir, "ffmpeg")
	whisper = filepath.Join(binDir, "whisper-cli")
	model = filepath.Join(binDir, "ggml-base.en.bin")

	ffprobeScript := `#!/bin/sh
cat <<'EOF'
{
  "format": {"duration": "3.5", "size": "1024", "bit_rate": "2400"},
  "streams": [
    {"index": 0, "codec_type": "video", "codec_name": "prores", "width": 1920, "height": 1080, "r_frame_rate": "24/1", "avg_frame_rate": "24/1", "color_space": "bt709"},
    {"index": 1, "codec_type": "audio", "codec_name": "pcm_s16le", "channels": 1, "sample_rate": "48000"}
  ]
}
EOF
`
	ffmpegScript := `#!/bin/sh
# Write empty file to last argument (wav output path).
for last; do :; done
: > "$last"
`
	whisperScript := `#!/bin/sh
prefix=""
while [ $# -gt 0 ]; do
  if [ "$1" = "-of" ]; then
    shift
    prefix="$1"
  fi
  shift
done
cat > "${prefix}.json" <<'EOF'
{
  "result": {"language": "en"},
  "transcription": [
    {"offsets": {"from": 0, "to": 1200}, "text": "Testing one two"}
  ]
}
EOF
`
	for p, body := range map[string]string{
		ffprobe: ffprobeScript,
		ffmpeg:  ffmpegScript,
		whisper: whisperScript,
	} {
		if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(model, []byte("fake-model"), 0o644); err != nil {
		t.Fatal(err)
	}
	return ffprobe, ffmpeg, whisper, model
}

func makeTestMediaFile(t *testing.T, mount, name string) (string, uint64) {
	t.Helper()
	p := filepath.Join(mount, name)
	if err := os.WriteFile(p, []byte("fake video content for "+name), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("missing syscall.Stat_t")
	}
	return p, uint64(st.Ino)
}

// TestGenerateTranscriptPreservesUnknownKeysEndToEnd exercises GenerateTranscript
// end-to-end for modern, legacy-only, and transitional dual-blob states.
func TestGenerateTranscriptPreservesUnknownKeysEndToEnd(t *testing.T) {
	ffprobe, ffmpeg, whisper, model := writeFakeTranscriptTools(t)

	t.Run("modern blob preserves unknown keys", func(t *testing.T) {
		mount := t.TempDir()
		store := freshStore(t)
		src, inode := makeTestMediaFile(t, mount, "clip.mov")
		derivPath := filepath.Join(mount, derivatives.DerivDirRel(inode))
		if err := os.MkdirAll(derivPath, 0o755); err != nil {
			t.Fatal(err)
		}
		seed := `{
  "logger_version": 1,
  "schema_version": "1.0",
  "indexed_at": "2026-08-01T00:00:00Z",
  "vendor_ext": {"id": 9007199254740993, "note": "a<b>&c"},
  "media": {"filename": "old.mov", "lens": "50mm"},
  "ai": {
    "image_embedding_global": "EMB1",
    "faces": [{"cluster_id": "c1", "t_ms": 10, "bbox": [0,0,1,1], "confidence": 0.9, "extra": 42}],
    "chapters": [{"t_ms": 0, "label": "Start"}],
    "ai_provider_summary": {"faces": "on-device"}
  }
}`
		blobFile := filepath.Join(derivPath, derivatives.AIBlobName)
		if err := os.WriteFile(blobFile, []byte(seed), 0o644); err != nil {
			t.Fatal(err)
		}

		res := GenerateTranscript(store, src, Options{
			Mount:        mount,
			Producer:     "linux-farm",
			FFprobeBin:   ffprobe,
			FFmpegBin:    ffmpeg,
			WhisperBin:   whisper,
			WhisperModel: model,
		})
		if res.Err != nil {
			t.Fatalf("GenerateTranscript: %v", res.Err)
		}
		raw, err := os.ReadFile(blobFile)
		if err != nil {
			t.Fatal(err)
		}
		s := string(raw)
		for _, want := range []string{
			`"vendor_ext": {"id": 9007199254740993, "note": "a<b>&c"}`,
			`"lens": "50mm"`,
			`"extra": 42`,
			`"chapters": [{"t_ms": 0, "label": "Start"}]`,
			`"faces": "on-device"`,
			`"Testing one two"`,
		} {
			if !strings.Contains(s, want) {
				t.Errorf("missing %s in written blob:\n%s", want, s)
			}
		}
	})

	t.Run("legacy-only blob keeps filename loupe_version and unknown keys", func(t *testing.T) {
		mount := t.TempDir()
		store := freshStore(t)
		src, inode := makeTestMediaFile(t, mount, "legacy.mov")
		derivPath := filepath.Join(mount, derivatives.DerivDirRel(inode))
		if err := os.MkdirAll(derivPath, 0o755); err != nil {
			t.Fatal(err)
		}
		seed := `{"loupe_version":1,"schema_version":"1.0","indexed_at":"2026-08-01T00:00:00Z","keep_me":12345678901234567890,"ai":{"faces":[{"cluster_id":"c2","t_ms":5,"bbox":[0,0,1,1],"confidence":0.8}]}}`
		legacyFile := filepath.Join(derivPath, derivatives.AIBlobNameLegacy)
		if err := os.WriteFile(legacyFile, []byte(seed), 0o644); err != nil {
			t.Fatal(err)
		}

		res := GenerateTranscript(store, src, Options{
			Mount:        mount,
			Producer:     "linux-farm",
			FFprobeBin:   ffprobe,
			FFmpegBin:    ffmpeg,
			WhisperBin:   whisper,
			WhisperModel: model,
		})
		if res.Err != nil {
			t.Fatalf("GenerateTranscript: %v", res.Err)
		}
		if _, err := os.Stat(filepath.Join(derivPath, derivatives.AIBlobName)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("must keep writing legacy file when only legacy exists, stat err=%v", err)
		}
		raw, err := os.ReadFile(legacyFile)
		if err != nil {
			t.Fatal(err)
		}
		s := string(raw)
		if !strings.Contains(s, `"loupe_version":1`) || strings.Contains(s, `"logger_version"`) {
			t.Errorf("legacy version key mismatch:\n%s", s)
		}
		if !strings.Contains(s, `"keep_me":12345678901234567890`) || !strings.Contains(s, `"c2"`) || !strings.Contains(s, `"Testing one two"`) {
			t.Errorf("legacy keys or transcript missing:\n%s", s)
		}
	})

	t.Run("fresh creation when absent", func(t *testing.T) {
		mount := t.TempDir()
		store := freshStore(t)
		src, inode := makeTestMediaFile(t, mount, "fresh.mov")
		res := GenerateTranscript(store, src, Options{
			Mount:        mount,
			Producer:     "linux-farm",
			FFprobeBin:   ffprobe,
			FFmpegBin:    ffmpeg,
			WhisperBin:   whisper,
			WhisperModel: model,
		})
		if res.Err != nil {
			t.Fatalf("GenerateTranscript fresh: %v", res.Err)
		}
		raw, err := os.ReadFile(filepath.Join(mount, derivatives.DerivBlobRel(inode, derivatives.AIBlobName)))
		if err != nil {
			t.Fatal(err)
		}
		var doc LoupeJSON
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("unmarshal fresh blob: %v\n%s", err, raw)
		}
		if doc.LoggerVersion != 1 || doc.SchemaVersion != "1.0" || doc.AI == nil || doc.AI.Transcript == nil || len(doc.AI.Transcript.Segments) != 1 {
			t.Fatalf("unexpected fresh doc: %+v", doc)
		}
	})

	t.Run("transitional dual blobs merge unknown keys and sub-kinds", func(t *testing.T) {
		mount := t.TempDir()
		store := freshStore(t)
		src, inode := makeTestMediaFile(t, mount, "dual.mov")
		derivPath := filepath.Join(mount, derivatives.DerivDirRel(inode))
		if err := os.MkdirAll(derivPath, 0o755); err != nil {
			t.Fatal(err)
		}
		legacySeed := `{"loupe_version":1,"schema_version":"1.0","legacy_ext":9007199254740993,"ai":{"image_embedding_global":"EMB-L","faces":[{"cluster_id":"c-leg","t_ms":10,"bbox":[0,0,1,1],"confidence":0.95,"extra_face":"yes"}],"ai_provider_summary":{"faces":"on-device"}}}`
		currentSeed := `{"logger_version":1,"schema_version":"1.0","current_ext":"cur-val","ai":{"image_embedding_global":null,"faces":[],"ai_provider_summary":{"other":"v1"}}}`
		if err := os.WriteFile(filepath.Join(derivPath, derivatives.AIBlobNameLegacy), []byte(legacySeed), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(derivPath, derivatives.AIBlobName), []byte(currentSeed), 0o644); err != nil {
			t.Fatal(err)
		}

		res := GenerateTranscript(store, src, Options{
			Mount:        mount,
			Producer:     "linux-farm",
			FFprobeBin:   ffprobe,
			FFmpegBin:    ffmpeg,
			WhisperBin:   whisper,
			WhisperModel: model,
		})
		if res.Err != nil {
			t.Fatalf("GenerateTranscript dual: %v", res.Err)
		}
		raw, err := os.ReadFile(filepath.Join(derivPath, derivatives.AIBlobName))
		if err != nil {
			t.Fatal(err)
		}
		s := string(raw)
		for _, want := range []string{
			`"legacy_ext":9007199254740993`,
			`"current_ext":"cur-val"`,
			`"EMB-L"`,
			`"extra_face":"yes"`,
			`"faces":"on-device"`,
			`"other":"v1"`,
			`"Testing one two"`,
		} {
			if !strings.Contains(s, want) {
				t.Errorf("missing %s in dual-merged blob:\n%s", want, s)
			}
		}
	})
}

// TestGenerateTranscriptRefusesCorruptExistingBlob verifies that a corrupt,
// unreadable, or symlinked AI blob is NEVER silently overwritten with an empty
// bundle, and the manifest is not updated on failure.
func TestGenerateTranscriptRefusesCorruptExistingBlob(t *testing.T) {
	ffprobe, ffmpeg, whisper, model := writeFakeTranscriptTools(t)

	t.Run("corrupt json stays untouched", func(t *testing.T) {
		mount := t.TempDir()
		store := freshStore(t)
		src, inode := makeTestMediaFile(t, mount, "corrupt.mov")
		derivPath := filepath.Join(mount, derivatives.DerivDirRel(inode))
		if err := os.MkdirAll(derivPath, 0o755); err != nil {
			t.Fatal(err)
		}
		corrupt := `{"logger_version": 1, "vendor_ext": "precious", "ai": {`
		blobFile := filepath.Join(derivPath, derivatives.AIBlobName)
		if err := os.WriteFile(blobFile, []byte(corrupt), 0o644); err != nil {
			t.Fatal(err)
		}

		res := GenerateTranscript(store, src, Options{
			Mount:        mount,
			Producer:     "linux-farm",
			FFprobeBin:   ffprobe,
			FFmpegBin:    ffmpeg,
			WhisperBin:   whisper,
			WhisperModel: model,
		})
		if res.Err == nil {
			t.Fatal("GenerateTranscript succeeded on corrupt ai.logger.json; want error")
		}
		after, err := os.ReadFile(blobFile)
		if err != nil {
			t.Fatal(err)
		}
		if string(after) != corrupt {
			t.Fatalf("corrupt file was modified:\ngot:  %q\nwant: %q", string(after), corrupt)
		}
		rows, err := store.Manifest(inode)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 0 {
			t.Fatalf("manifest updated despite corrupt blob error: %+v", rows)
		}
	})

	t.Run("corrupt legacy beside valid current fails without clobbering", func(t *testing.T) {
		mount := t.TempDir()
		store := freshStore(t)
		src, inode := makeTestMediaFile(t, mount, "dual-corrupt.mov")
		derivPath := filepath.Join(mount, derivatives.DerivDirRel(inode))
		if err := os.MkdirAll(derivPath, 0o755); err != nil {
			t.Fatal(err)
		}
		corruptLegacy := `not-json`
		validCurrent := `{"logger_version":1,"schema_version":"1.0","keep":"yes"}`
		legacyFile := filepath.Join(derivPath, derivatives.AIBlobNameLegacy)
		currentFile := filepath.Join(derivPath, derivatives.AIBlobName)
		if err := os.WriteFile(legacyFile, []byte(corruptLegacy), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(currentFile, []byte(validCurrent), 0o644); err != nil {
			t.Fatal(err)
		}

		res := GenerateTranscript(store, src, Options{
			Mount:        mount,
			Producer:     "linux-farm",
			FFprobeBin:   ffprobe,
			FFmpegBin:    ffmpeg,
			WhisperBin:   whisper,
			WhisperModel: model,
		})
		if res.Err == nil {
			t.Fatal("GenerateTranscript succeeded with corrupt ai.loupe.json; want error")
		}
		gotCur, _ := os.ReadFile(currentFile)
		if string(gotCur) != validCurrent {
			t.Fatalf("current file modified on legacy parse error: %q", string(gotCur))
		}
	})

	t.Run("symlinked ai blob refused", func(t *testing.T) {
		mount := t.TempDir()
		store := freshStore(t)
		src, inode := makeTestMediaFile(t, mount, "symlink.mov")
		derivPath := filepath.Join(mount, derivatives.DerivDirRel(inode))
		if err := os.MkdirAll(derivPath, 0o755); err != nil {
			t.Fatal(err)
		}
		outside := filepath.Join(t.TempDir(), "victim.json")
		if err := os.WriteFile(outside, []byte(`{"victim":true}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(derivPath, derivatives.AIBlobName)); err != nil {
			t.Fatal(err)
		}

		res := GenerateTranscript(store, src, Options{
			Mount:        mount,
			Producer:     "linux-farm",
			FFprobeBin:   ffprobe,
			FFmpegBin:    ffmpeg,
			WhisperBin:   whisper,
			WhisperModel: model,
		})
		if res.Err == nil {
			t.Fatal("GenerateTranscript succeeded on symlinked ai.logger.json; want error")
		}
		gotOutside, _ := os.ReadFile(outside)
		if string(gotOutside) != `{"victim":true}` {
			t.Fatalf("symlink target was modified: %q", string(gotOutside))
		}
	})

	t.Run("directory at ai blob name refused", func(t *testing.T) {
		mount := t.TempDir()
		store := freshStore(t)
		src, inode := makeTestMediaFile(t, mount, "dirblob.mov")
		derivPath := filepath.Join(mount, derivatives.DerivDirRel(inode))
		if err := os.MkdirAll(filepath.Join(derivPath, derivatives.AIBlobName), 0o755); err != nil {
			t.Fatal(err)
		}

		res := GenerateTranscript(store, src, Options{
			Mount:        mount,
			Producer:     "linux-farm",
			FFprobeBin:   ffprobe,
			FFmpegBin:    ffmpeg,
			WhisperBin:   whisper,
			WhisperModel: model,
		})
		if res.Err == nil || !errors.Is(res.Err, derivatives.ErrNotRegular) {
			t.Fatalf("directory at ai blob name: err=%v, want ErrNotRegular", res.Err)
		}
	})

	t.Run("unreadable existing blob refused", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses 0000 mode check")
		}
		mount := t.TempDir()
		store := freshStore(t)
		src, inode := makeTestMediaFile(t, mount, "unreadable.mov")
		derivPath := filepath.Join(mount, derivatives.DerivDirRel(inode))
		if err := os.MkdirAll(derivPath, 0o755); err != nil {
			t.Fatal(err)
		}
		blobFile := filepath.Join(derivPath, derivatives.AIBlobName)
		if err := os.WriteFile(blobFile, []byte(`{"logger_version":1}`), 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(blobFile, 0o644) })

		res := GenerateTranscript(store, src, Options{
			Mount:        mount,
			Producer:     "linux-farm",
			FFprobeBin:   ffprobe,
			FFmpegBin:    ffmpeg,
			WhisperBin:   whisper,
			WhisperModel: model,
		})
		if res.Err == nil || !errors.Is(res.Err, os.ErrPermission) {
			t.Fatalf("unreadable blob: err=%v, want permission error", res.Err)
		}
		_ = os.Chmod(blobFile, 0o644)
		got, err := os.ReadFile(blobFile)
		if err != nil || string(got) != `{"logger_version":1}` {
			t.Fatalf("unreadable blob was modified: %q err=%v", string(got), err)
		}
	})

	t.Run("wrong-typed known fields and duplicate keys stay untouched end-to-end", func(t *testing.T) {
		for name, bad := range map[string]string{
			"schema_version number": `{"logger_version":1,"schema_version":123}`,
			"faces string element":  `{"logger_version":1,"ai":{"faces":["bad"]}}`,
			"duplicate transcript":  `{"logger_version":1,"ai":{"transcript":null,"transcript":null}}`,
		} {
			t.Run(name, func(t *testing.T) {
				mount := t.TempDir()
				store := freshStore(t)
				src, inode := makeTestMediaFile(t, mount, "bad.mov")
				derivPath := filepath.Join(mount, derivatives.DerivDirRel(inode))
				if err := os.MkdirAll(derivPath, 0o755); err != nil {
					t.Fatal(err)
				}
				blobFile := filepath.Join(derivPath, derivatives.AIBlobName)
				if err := os.WriteFile(blobFile, []byte(bad), 0o644); err != nil {
					t.Fatal(err)
				}
				res := GenerateTranscript(store, src, Options{
					Mount:        mount,
					Producer:     "linux-farm",
					FFprobeBin:   ffprobe,
					FFmpegBin:    ffmpeg,
					WhisperBin:   whisper,
					WhisperModel: model,
				})
				if !errors.Is(res.Err, ErrNotAIBlob) {
					t.Fatalf("GenerateTranscript(%s): err=%v, want ErrNotAIBlob", name, res.Err)
				}
				after, err := os.ReadFile(blobFile)
				if err != nil || string(after) != bad {
					t.Fatalf("file modified: got=%q want=%q err=%v", string(after), bad, err)
				}
				rows, err := store.Manifest(inode)
				if err != nil || len(rows) != 0 {
					t.Fatalf("manifest updated despite refusal: rows=%+v err=%v", rows, err)
				}
			})
		}
	})
}
