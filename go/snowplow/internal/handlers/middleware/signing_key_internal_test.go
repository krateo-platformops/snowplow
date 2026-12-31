package middleware

// ForgetSigningKeyWarnForTest makes the next key that a key set lacks a WARN again.
func ForgetSigningKeyWarnForTest() { keySetLacksKeyNoted.Store(false) }
