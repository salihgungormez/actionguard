package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// Direct configuration and a secret file are mutually exclusive. Docker secret
// modes are platform-dependent; the containing mount/OS account is trusted.
func configuredSecret(name string) (string, error) {
	v, file := os.Getenv(name), os.Getenv(name+"_FILE")
	if v != "" && file != "" {
		return "", errors.New("ambiguous secret configuration")
	}
	if file == "" {
		return v, nil
	}
	if !filepath.IsAbs(file) {
		return "", errors.New("absolute secret path required")
	}
	f, e := os.OpenFile(file, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if e != nil {
		return "", errors.New("secret file unavailable")
	}
	defer f.Close()
	s, e := f.Stat()
	if e != nil || !s.Mode().IsRegular() || s.Size() > 16384 {
		return "", errors.New("invalid secret file")
	}
	b, e := io.ReadAll(io.LimitReader(f, 16385))
	if e != nil || len(b) > 16384 {
		return "", errors.New("secret file read failed")
	}
	return strings.TrimSpace(string(b)), nil
}
