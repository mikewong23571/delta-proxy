package delta

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
)

var (
	// ErrUnsupportedEncoding is returned for unknown Content-Encoding values.
	ErrUnsupportedEncoding = errors.New("unsupported content encoding")
	// ErrPayloadTooLarge is returned when decompressed data exceeds the limit.
	ErrPayloadTooLarge = errors.New("payload too large")
	// ErrInvalidCompressionLevel is returned for out-of-range zstd levels.
	ErrInvalidCompressionLevel = errors.New("invalid compression level")
)

var encoders sync.Map

func getEncoder(level int) (*zstd.Encoder, error) {
	if level < 1 || level > 22 {
		return nil, fmt.Errorf("%w: %d", ErrInvalidCompressionLevel, level)
	}
	if v, ok := encoders.Load(level); ok {
		return v.(*zstd.Encoder), nil
	}
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(level)),
		zstd.WithZeroFrames(true),
	)
	if err != nil {
		return nil, err
	}
	actual, loaded := encoders.LoadOrStore(level, enc)
	if loaded {
		enc.Close()
		return actual.(*zstd.Encoder), nil
	}
	return enc, nil
}

// Compress compresses data with zstd. It falls back to gzip if the zstd
// encoder cannot be initialized or produces no frame. It returns the
// compressed bytes, the Content-Encoding value to use, and an error for
// invalid arguments.
func Compress(data []byte, level int) ([]byte, string, error) {
	enc, err := getEncoder(level)
	if err != nil {
		return nil, "", err
	}
	out := enc.EncodeAll(data, nil)
	if len(out) > 0 {
		return out, "zstd", nil
	}
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, 6)
	if err != nil {
		return nil, "", err
	}
	if _, err := zw.Write(data); err != nil {
		return nil, "", err
	}
	if err := zw.Close(); err != nil {
		return nil, "", err
	}
	return buf.Bytes(), "gzip", nil
}

// Decompress decodes data according to encoding ("", "identity", "gzip",
// "zstd"). A positive maxBytes bounds decompressed output and zstd decoder
// window/memory (with an 8 MiB minimum window for interoperability). Values
// <= 0 disable these caller-side bounds; the zstd library defaults still apply
// (512 MiB window, 64 GiB decoded limit).
func Decompress(data []byte, encoding string, maxBytes int64) ([]byte, error) {
	enc := strings.ToLower(strings.TrimSpace(encoding))
	var reader io.Reader
	switch enc {
	case "", "identity":
		if maxBytes > 0 && int64(len(data)) > maxBytes {
			return nil, ErrPayloadTooLarge
		}
		return data, nil
	case "gzip":
		zr, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("gzip decode: %w", err)
		}
		defer zr.Close()
		reader = zr
	case "zstd":
		opts := []zstd.DOption{zstd.WithDecoderConcurrency(1)}
		if maxBytes > 0 {
			// Standard zstd streaming encoders use windows up to 8 MiB.
			// Allow at least that much so small output limits remain
			// interoperable with external encoders; the output limit is
			// enforced separately by LimitReader below.
			const minWindow = 8 << 20
			window := uint64(maxBytes)
			if window < minWindow {
				window = minWindow
			}
			memory := uint64(maxBytes)
			if memory < minWindow {
				memory = minWindow
			}
			opts = append(opts, zstd.WithDecoderMaxWindow(window), zstd.WithDecoderMaxMemory(memory))
		}
		dec, err := zstd.NewReader(bytes.NewReader(data), opts...)
		if err != nil {
			return nil, fmt.Errorf("zstd decode: %w", err)
		}
		defer dec.Close()
		reader = dec
	default:
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedEncoding, encoding)
	}
	if maxBytes <= 0 {
		return io.ReadAll(reader)
	}
	out, err := io.ReadAll(io.LimitReader(reader, maxBytes+1))
	if err != nil {
		if errors.Is(err, zstd.ErrDecoderSizeExceeded) || errors.Is(err, zstd.ErrWindowSizeExceeded) {
			return nil, ErrPayloadTooLarge
		}
		return nil, err
	}
	if int64(len(out)) > maxBytes {
		return nil, ErrPayloadTooLarge
	}
	return out, nil
}
