package auth

import "testing"

func TestHashAndVerifyPassword(t *testing.T) {
	hash, err := HashPassword("correct horse battery staple")
	if err != nil {
		t.Fatal(err)
	}

	if !VerifyPassword(hash, "correct horse battery staple") {
		t.Fatal("expected password to verify")
	}
	if VerifyPassword(hash, "wrong password") {
		t.Fatal("wrong password must not verify")
	}
}

func TestVerifyPasswordRejectsMalformedHashes(t *testing.T) {
	for _, hash := range []string{
		"",
		"!locked",
		"$argon2id$v=19$m=65536,t=3,p=2$notbase64$notbase64",
		"$argon2i$v=19$m=65536,t=3,p=2$c2FsdA$aGFzaA",
		"$argon2id$v=18$m=65536,t=3,p=2$c2FsdA$aGFzaA",
	} {
		if VerifyPassword(hash, "anything") {
			t.Fatalf("malformed hash %q must not verify", hash)
		}
	}
}

func TestPasswordPolicy(t *testing.T) {
	if ValidatePassword("short") {
		t.Fatal("short password must be rejected")
	}
	if !ValidatePassword("12345678") {
		t.Fatal("8-character password must be accepted")
	}
	if ValidatePassword(string(make([]byte, MaxPasswordLength+1))) {
		t.Fatal("oversized password must be rejected")
	}
}

func TestEmailPolicy(t *testing.T) {
	valid := []string{"a@b.co", "user.name+tag@example.com"}
	for _, email := range valid {
		if !ValidateEmail(email) {
			t.Fatalf("expected %q to be valid", email)
		}
	}

	invalid := []string{
		"", "plain", "a@b", "@example.com", "a@.example.com",
		"a@example.com.", "Display Name <a@example.com>",
	}
	for _, email := range invalid {
		if ValidateEmail(email) {
			t.Fatalf("expected %q to be invalid", email)
		}
	}

	if NormalizeEmail("  User@Example.COM ") != "user@example.com" {
		t.Fatal("email normalization failed")
	}
}
