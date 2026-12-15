package com.example.payments;

import java.time.Instant;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;

@Entity
public class AuditEntry {

    @Id
    @GeneratedValue
    private Long id;
    private String txId;
    private String action;
    private Instant recordedAt;

    protected AuditEntry() {}

    AuditEntry(String txId) {
        this.txId = txId;
        this.action = "PROCESSING_ATTEMPT";
        this.recordedAt = Instant.now();
    }

    public Long getId() { return id; }
    public String getTxId() { return txId; }
    public String getAction() { return action; }
    public Instant getRecordedAt() { return recordedAt; }
}
