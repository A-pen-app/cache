package cache

import "fmt"

var ErrorNotFound = fmt.Errorf("not found")

// ErrorDecode means the key was read but holds something else than asked for,
// as when its type changed. Redis itself works.
var ErrorDecode = fmt.Errorf("decode failed")
