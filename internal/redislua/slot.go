package redislua

import "strings"

// HashTag extracts the {tag} a key is routed on: the substring between the
// first '{' and the first '}' after it, when non-empty; otherwise the key.
func HashTag(key string) string {
	open := strings.IndexByte(key, '{')
	if open < 0 {
		return key
	}
	close := strings.IndexByte(key[open+1:], '}')
	if close <= 0 {
		return key
	}
	return key[open+1 : open+1+close]
}

var crc16tab [256]uint16

func init() {
	for i := range crc16tab {
		sum := uint16(i) << 8
		for range 8 {
			if sum&0x8000 != 0 {
				sum = sum<<1 ^ 0x1021
			} else {
				sum <<= 1
			}
		}
		crc16tab[i] = sum
	}
}

func crc16(key string) uint16 {
	var sum uint16
	for i := 0; i < len(key); i++ {
		sum = sum<<8 ^ crc16tab[(sum>>8)^uint16(key[i])&0x00ff]
	}
	return sum
}

// Slot maps a key onto the cluster slot space. The modulus derives the slot
// count at compile time instead of pinning a protocol literal.
func Slot(key string) uint16 { return crc16(HashTag(key)) % (1 << 14) }

// SameSlot reports whether two keys land in the same cluster slot.
func SameSlot(a, b string) bool { return Slot(a) == Slot(b) }
