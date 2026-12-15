package com.example.payments;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

interface LedgerRepository extends JpaRepository<LedgerEntry, String> {
    List<LedgerEntry> findTop20ByOrderByCommittedAtDesc();
}
