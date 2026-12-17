package transform

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
	"github.com/tetratelabs/wazero/sys"
)

const (
	defaultWASMTimeoutMs   = 2000
	maxWASMTimeoutMs       = 30000
	defaultWASMMemoryPages = 256  // 16 MiB (64 KiB per page)
	maxWASMMemoryPages     = 4096 // 256 MiB
)

var wasmMagic = []byte{0x00, 0x61, 0x73, 0x6d}

// decodeWASMCode decodes base64-encoded WebAssembly binary bytes and checks the
// standard \x00asm magic header.
func decodeWASMCode(code string) ([]byte, error) {
	trimmed := strings.TrimSpace(code)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: wasm module code (base64-encoded .wasm bytes) is required", ErrInvalidTransform)
	}
	trimmed = strings.TrimPrefix(trimmed, "data:application/wasm;base64,")
	trimmed = strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == ' ' || r == '\t' {
			return -1
		}
		return r
	}, trimmed)

	raw, err := base64.StdEncoding.DecodeString(trimmed)
	if err != nil {
		raw, err = base64.RawStdEncoding.DecodeString(trimmed)
		if err != nil {
			return nil, fmt.Errorf("%w: wasm code must be valid base64-encoded .wasm binary: %v", ErrInvalidTransform, err)
		}
	}
	if len(raw) < 8 || !bytes.Equal(raw[:4], wasmMagic) {
		return nil, fmt.Errorf("%w: invalid wasm binary (missing \\x00asm header)", ErrInvalidTransform)
	}
	return raw, nil
}

// validateWASMModule decodes and compiles the WASM module with wazero to verify
// it is a valid WebAssembly module before registration.
func validateWASMModule(code string) ([]byte, error) {
	raw, err := decodeWASMCode(code)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	rt := wazero.NewRuntimeWithConfig(ctx, wazero.NewRuntimeConfig().WithCloseOnContextDone(true))
	defer rt.Close(context.Background())

	if _, err := rt.CompileModule(ctx, raw); err != nil {
		return nil, fmt.Errorf("%w: wasm compilation failed: %v", ErrInvalidTransform, err)
	}
	return raw, nil
}

func wasmConfigLimits(cfg map[string]string) (time.Duration, uint32) {
	timeoutMs := defaultWASMTimeoutMs
	maxPages := uint32(defaultWASMMemoryPages)
	if cfg != nil {
		if v := strings.TrimSpace(cfg["timeout_ms"]); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				if n > maxWASMTimeoutMs {
					n = maxWASMTimeoutMs
				}
				timeoutMs = n
			}
		}
		if v := strings.TrimSpace(cfg["max_memory_pages"]); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				if n > maxWASMMemoryPages {
					n = maxWASMMemoryPages
				}
				maxPages = uint32(n)
			}
		}
	}
	return time.Duration(timeoutMs) * time.Millisecond, maxPages
}

// executeWASM compiles and executes a real WebAssembly (WASI stdin->stdout)
// module using wazero with memory limits and a context timeout.
func executeWASM(t *Transform, payload []byte) ([]byte, bool, error) {
	wasmBytes, err := decodeWASMCode(t.Code)
	if err != nil {
		return nil, false, err
	}

	timeout, maxPages := wasmConfigLimits(t.Config)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	rCfg := wazero.NewRuntimeConfig().
		WithCloseOnContextDone(true).
		WithMemoryLimitPages(maxPages)

	start := time.Now()
	rt := wazero.NewRuntimeWithConfig(ctx, rCfg)
	defer rt.Close(context.Background())

	if _, err := wasi_snapshot_preview1.Instantiate(ctx, rt); err != nil {
		return nil, false, fmt.Errorf("failed to instantiate WASI host: %w", err)
	}

	compiled, err := rt.CompileModule(ctx, wasmBytes)
	if err != nil {
		return nil, false, fmt.Errorf("%w: wasm compilation failed: %v", ErrInvalidTransform, err)
	}

	var stdout, stderr bytes.Buffer
	modName := t.Name
	if modName == "" {
		modName = "wasm-transform"
	}

	modCfg := wazero.NewModuleConfig().
		WithName(modName).
		WithStdin(bytes.NewReader(payload)).
		WithStdout(&stdout).
		WithStderr(&stderr).
		WithArgs(modName)

	mod, err := rt.InstantiateModule(ctx, compiled, modCfg)
	t.LastExecutionUs = time.Since(start).Microseconds()
	if err != nil {
		var exitErr *sys.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 0 {
			// Clean WASI proc_exit(0)
		} else {
			if ctx.Err() != nil {
				return nil, false, fmt.Errorf("wasm execution timed out after %v: %w", timeout, ctx.Err())
			}
			if stderr.Len() > 0 {
				return nil, false, fmt.Errorf("wasm execution failed: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
			}
			return nil, false, fmt.Errorf("wasm execution failed: %w", err)
		}
	}
	if mod != nil {
		_ = mod.Close(context.Background())
	}

	out := stdout.Bytes()
	if len(out) == 0 {
		// Empty stdout signals the message was filtered/dropped by the WASM module.
		return nil, true, nil
	}
	return out, false, nil
}
