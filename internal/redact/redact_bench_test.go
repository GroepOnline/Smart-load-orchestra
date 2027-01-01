package redact

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

var (
	benchSinkStr   string
	benchSinkBool  bool
	benchSinkBytes []byte
	benchSinkSlice []string
)

func BenchmarkNormalizeKey(b *testing.B) {
	b.Run("AlreadyNormalized", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkStr = NormalizeKey("duration")
		}
	})
	b.Run("MixedDelimited", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkStr = NormalizeKey("X-Request_Trace.ID")
		}
	})
	b.Run("Unicode", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkStr = NormalizeKey("X-Clé_Token-Ü")
		}
	})
}

func BenchmarkIsSensitiveKey(b *testing.B) {
	b.Run("BenignKey", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkBool = IsSensitiveKey("request_trace_id")
		}
	})
	b.Run("SensitiveKey", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkBool = IsSensitiveKey("X.API.Key")
		}
	})
}

func BenchmarkScrubStringValue(b *testing.B) {
	benignPlain := "job accepted in pool default-eu-west-1 attempt=att_01JXYZ89012345678901234567"
	benignKV := "level=info msg=dispatch_complete pool=gpu-a100 status=200 duration_ms=14 retries=0"
	benignJSON := `{"event":"job.started","job_id":"job_01JXYZ","pool":"default","attempt":1,"ok":true}`
	urlCred := "dialing upstream redis://default:supersecretpass@valkey-primary.internal:6379/0 failed"
	bearer := "upstream rejected request with Authorization: Bearer " + "eyJhbGciOiJFUzI1NiJ9." + "payload.sig"
	kvSecret := "config loaded api_key=" + "bench_fixture_val_000001" + " status=ok pool=default"
	jsonSecret := `{"access_token":"` + "bench_fixture_tok_001" + `","pool":"default","ok":true}`

	cases := []struct {
		name string
		in   string
	}{
		{"BenignPlain", benignPlain},
		{"BenignKV", benignKV},
		{"BenignJSON", benignJSON},
		{"URLCred", urlCred},
		{"Bearer", bearer},
		{"KVSecret", kvSecret},
		{"JSONSecret", jsonSecret},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				benchSinkStr, benchSinkBool = ScrubStringValue(tc.in)
			}
		})
	}
}

func buildBenchSecrets(n int) [][]byte {
	out := make([][]byte, n)
	for i := range n {
		out[i] = fmt.Appendf(nil, "injected-secret-value-%02d-xyz987654321", i)
	}
	return out
}

func BenchmarkLogRedactorScrub(b *testing.B) {
	cleanLine := "2027-01-01T08:00:00Z INFO runner.exec step=build target=linux/amd64 compiled 42 packages in 1.84s"
	defaultR := DefaultPatternRedactor()
	secrets := buildBenchSecrets(12)
	exactR := NewLogRedactor(secrets)
	exactHitLine := "2027-01-01T08:00:00Z WARN env dump value=" + string(secrets[7]) + " exit=0"
	tokenHitLine := "2027-01-01T08:00:00Z INFO git push using " + "ghp_" + strings.Repeat("A", 36) + " done"

	b.Run("DefaultClean", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkStr = defaultR.Scrub(cleanLine)
		}
	})
	b.Run("Exact12SecretsClean", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkStr = exactR.Scrub(cleanLine)
		}
	})
	b.Run("Exact12SecretsHit", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkStr = exactR.Scrub(exactHitLine)
		}
	})
	b.Run("CommonTokenHit", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkStr = defaultR.Scrub(tokenHitLine)
		}
	})
}

func BenchmarkLogRedactorScrubBytes(b *testing.B) {
	cleanChunk := []byte(strings.Repeat("2027-01-01T08:00:00Z INFO step=test pkg=./internal/domain ok 0.042s\n", 16))
	secrets := buildBenchSecrets(12)
	exactR := NewLogRedactor(secrets)
	hitChunk := append(bytes.Clone(cleanChunk[:512]), append([]byte("secret="), secrets[3]...)...)

	b.Run("Exact12Clean1KB", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(cleanChunk)))
		for b.Loop() {
			benchSinkBytes = exactR.ScrubBytes(cleanChunk)
		}
	})
	b.Run("Exact12Hit", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(hitChunk)))
		for b.Loop() {
			benchSinkBytes = exactR.ScrubBytes(hitChunk)
		}
	})
}

func BenchmarkLogRedactorRedactBatch(b *testing.B) {
	defaultR := DefaultPatternRedactor()
	cleanBatch := make([]string, 64)
	for i := range cleanBatch {
		cleanBatch[i] = fmt.Sprintf("2027-01-01T08:00:%02dZ INFO worker=node-01 attempt=att_01JXYZ line=%d status=running", i%60, i)
	}
	splitBatch := append([]string(nil), cleanBatch...)
	ghTok := "ghp_" + strings.Repeat("K", 36)
	splitBatch[31] = "pushing ref with " + ghTok[:18]
	splitBatch[32] = ghTok[18:] + " completed"

	b.Run("Clean64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkSlice = defaultR.RedactBatch(cleanBatch, 4096)
		}
	})
	b.Run("SplitToken64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkSlice = defaultR.RedactBatch(splitBatch, 4096)
		}
	})
}

func BenchmarkStreamRedactorWrite(b *testing.B) {
	secrets := buildBenchSecrets(12)
	exactR := NewLogRedactor(secrets)
	cleanChunk := []byte(strings.Repeat("2027-01-01T08:00:00Z INFO compiling module pkg/runner/exec.go elapsed=12ms\n", 16))
	hitChunk := append(bytes.Clone(cleanChunk[:512]), append([]byte(" leaked="+string(secrets[5])+"\n"), cleanChunk[512:]...)...)

	b.Run("Exact12Clean1KB", func(b *testing.B) {
		sr := NewStreamRedactor(exactR, 64*1024)
		b.ReportAllocs()
		b.SetBytes(int64(len(cleanChunk)))
		for b.Loop() {
			benchSinkBytes = sr.Write(cleanChunk)
		}
		_ = sr.Flush()
	})
	b.Run("Exact12Hit1KB", func(b *testing.B) {
		sr := NewStreamRedactor(exactR, 64*1024)
		b.ReportAllocs()
		b.SetBytes(int64(len(hitChunk)))
		for b.Loop() {
			benchSinkBytes = sr.Write(hitChunk)
		}
		_ = sr.Flush()
	})
}
