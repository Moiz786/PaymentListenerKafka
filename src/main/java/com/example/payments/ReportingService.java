package com.example.payments;

import java.util.List;

import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ReportingService {

    private final AccountRepository accounts;
    private final LedgerRepository ledger;
    private final AuditRepository audits;
    private final SampleRepository samples;

    ReportingService(AccountRepository accounts, LedgerRepository ledger,
                     AuditRepository audits, SampleRepository samples) {
        this.accounts = accounts;
        this.ledger = ledger;
        this.audits = audits;
        this.samples = samples;
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public Report report() {
        var entries = ledger.findTop20ByOrderByCommittedAtDesc();
        return new Report(ledger.count(), accounts.findAll(Sort.by("id")),
                entries, audits.findTop20ByOrderByIdDesc());
    }

    @Transactional(readOnly = true)
    public long committedCount() {
        return ledger.count();
    }

    @Transactional(readOnly = true)
    public List<SampleTransaction> samples() {
        return samples.findAll(Sort.by("txId"));
    }

    record Report(long committed, List<Account> accounts, List<LedgerEntry> ledger, List<AuditEntry> audits) {}
}
