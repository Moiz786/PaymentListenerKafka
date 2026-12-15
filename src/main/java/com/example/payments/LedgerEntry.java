package com.example.payments;

import java.math.BigDecimal;
import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;

@Entity
public class LedgerEntry {

    @Id
    private String txId;
    private String accountFrom;
    private String accountTo;
    @Column(precision = 19, scale = 2)
    private BigDecimal amount;
    private String currency;
    @Enumerated(EnumType.STRING)
    private TransferRequest.Type txType;
    private String description;
    private Instant committedAt;

    protected LedgerEntry() {}

    LedgerEntry(TransferEvent event) {
        TransferRequest transfer = event.transfer();
        txId = event.txId();
        accountFrom = transfer.accountFrom();
        accountTo = transfer.accountTo();
        amount = transfer.amount();
        currency = transfer.currency();
        txType = transfer.txType();
        description = transfer.description();
        committedAt = Instant.now();
    }

    public String getTxId() { return txId; }
    public String getAccountFrom() { return accountFrom; }
    public String getAccountTo() { return accountTo; }
    public BigDecimal getAmount() { return amount; }
    public String getCurrency() { return currency; }
    public TransferRequest.Type getTxType() { return txType; }
    public String getDescription() { return description; }
    public Instant getCommittedAt() { return committedAt; }
}
