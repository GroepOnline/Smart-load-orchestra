//go:build windows

package credstore

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	winCredTypeGeneric         = 1
	winCredPersistLocalMachine = 2
	winErrNotFound             = syscall.Errno(1168)
)

var (
	advapi32DLL   = windows.NewLazySystemDLL("advapi32.dll")
	procCredRead  = advapi32DLL.NewProc("CredReadW")
	procCredWrite = advapi32DLL.NewProc("CredWriteW")
	procCredDel   = advapi32DLL.NewProc("CredDeleteW")
	procCredFree  = advapi32DLL.NewProc("CredFree")
)

type winCredential struct {
	Flags              uint32
	Type               uint32
	TargetName         *uint16
	Comment            *uint16
	LastWritten        windows.Filetime
	CredentialBlobSize uint32
	CredentialBlob     *byte
	Persist            uint32
	AttributeCount     uint32
	Attributes         uintptr
	TargetAlias        *uint16
	UserName           *uint16
}

type windowsCredentialStore struct {
	service string
}

func newOSKeychainStore(service string) (CredentialStore, error) {
	if err := advapi32DLL.Load(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrKeychainUnavailable, err)
	}
	return &windowsCredentialStore{service: service}, nil
}

func (s *windowsCredentialStore) Backend() string { return "windows-credman" }

func (s *windowsCredentialStore) targetName(key string) (string, error) {
	normKey, err := NormalizeCredentialKey(key)
	if err != nil {
		return "", err
	}
	return s.service + ":" + normKey, nil
}

func (s *windowsCredentialStore) Load(_ context.Context, key string) (*SessionCredentials, error) {
	target, err := s.targetName(key)
	if err != nil {
		return nil, err
	}
	targetUTF16, err := windows.UTF16PtrFromString(target)
	if err != nil {
		return nil, err
	}
	var credPtr *winCredential
	r1, _, callErr := procCredRead.Call(
		uintptr(unsafe.Pointer(targetUTF16)),
		uintptr(winCredTypeGeneric),
		0,
		uintptr(unsafe.Pointer(&credPtr)),
	)
	if r1 == 0 {
		if errors.Is(callErr, winErrNotFound) {
			return nil, ErrCredentialsNotFound
		}
		return nil, fmt.Errorf("auth: windows credential read failed: %w", callErr)
	}
	defer func() { _, _, _ = procCredFree.Call(uintptr(unsafe.Pointer(credPtr))) }()
	if credPtr == nil || credPtr.CredentialBlobSize == 0 || credPtr.CredentialBlob == nil {
		return nil, ErrCredentialsNotFound
	}
	blob := unsafe.Slice(credPtr.CredentialBlob, credPtr.CredentialBlobSize)
	return decodeSessionPayload(blob)
}

func (s *windowsCredentialStore) Save(_ context.Context, key string, creds *SessionCredentials) error {
	target, err := s.targetName(key)
	if err != nil {
		return err
	}
	payload, err := encodeSessionPayload(creds)
	if err != nil {
		return err
	}
	targetUTF16, err := windows.UTF16PtrFromString(target)
	if err != nil {
		return err
	}
	userUTF16, err := windows.UTF16PtrFromString(creds.ClientID)
	if err != nil {
		return err
	}
	cred := winCredential{
		Type:               winCredTypeGeneric,
		TargetName:         targetUTF16,
		CredentialBlobSize: uint32(len(payload)),
		CredentialBlob:     &payload[0],
		Persist:            winCredPersistLocalMachine,
		UserName:           userUTF16,
	}
	r1, _, callErr := procCredWrite.Call(uintptr(unsafe.Pointer(&cred)), 0)
	if r1 == 0 {
		return fmt.Errorf("auth: windows credential write failed: %w", callErr)
	}
	return nil
}

func (s *windowsCredentialStore) Delete(_ context.Context, key string) error {
	target, err := s.targetName(key)
	if err != nil {
		return err
	}
	targetUTF16, err := windows.UTF16PtrFromString(target)
	if err != nil {
		return err
	}
	r1, _, callErr := procCredDel.Call(
		uintptr(unsafe.Pointer(targetUTF16)),
		uintptr(winCredTypeGeneric),
		0,
	)
	if r1 == 0 {
		if errors.Is(callErr, winErrNotFound) {
			return ErrCredentialsNotFound
		}
		return fmt.Errorf("auth: windows credential delete failed: %w", callErr)
	}
	return nil
}
