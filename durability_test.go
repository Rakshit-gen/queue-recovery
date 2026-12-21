package main

import (
	"path/filepath"
	"testing"
)

func TestEffectJournalRetainsDedupeAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "effects.log")
	journal, err := openEffectJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if applied, err := journal.apply("0/1", true); err != nil || !applied {
		t.Fatalf("first effect: %v %v", applied, err)
	}
	if err := journal.close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := openEffectJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.close()
	if applied, err := reopened.apply("0/1", true); err != nil || applied {
		t.Fatalf("reopened effect replay: %v %v", applied, err)
	}
	if applied, err := reopened.apply("0/1", false); err != nil || !applied || reopened.seen["0/1"] != 2 {
		t.Fatalf("negative control did not record the duplicate effect: %v %v", applied, err)
	}
}

func TestDurabilityOracleAcceptsOnlyExpectedFailure(t *testing.T) {
	control := durableProfile{fsync: "always", rollback: true, repair: true, redisDedupe: true}
	result := durabilityTrial{Accepted: 24, MissingAtRestart: 12, ReAdmitted: 12, Recovered: 20, Dead: 4, DuplicateEffects: 4}
	result.verify(control, 12)
	if !result.ExpectationMet {
		t.Fatalf("negative control should show exactly four duplicates: %v", result.Problems)
	}
	result.verify(durableProfile{fsync: "always", rollback: true, repair: true}, 12)
	if result.ExpectationMet {
		t.Fatal("safe repair must reject duplicate effects")
	}
}
